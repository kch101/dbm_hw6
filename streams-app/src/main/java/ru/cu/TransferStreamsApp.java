package ru.cu;

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.StateRestoreListener;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.Stores;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

public class TransferStreamsApp {
    private static final String SEEN_STORE = "seen-transfers";
    private static final String BALANCE_STORE = "account-balances";
    private static final long SEEN_TTL_MS = Duration.ofMinutes(5).toMillis();

    record CheckedTransfer(String raw, String debit, String credit, long amount, boolean duplicate) { }

    record Config(String bootstrap, String inputTopic, String outputPrefix, String guarantee) {

        static Config fromEnv() {
            return new Config(
                env("BOOTSTRAP", "kafka-1:9092,kafka-2:9092,kafka-3:9092"),
                env("INPUT_TOPIC", "transfers"),
                env("OUTPUT_PREFIX", null),
                env("GUARANTEE", "exactly_once")
            );
        }

        String ledgerTopic() { return outputPrefix + ".ledger"; }
        String balancesTopic() { return outputPrefix + ".balances"; }
        String duplicatesTopic() { return outputPrefix + ".duplicates"; }

        private static String env(String name, String defaultValue) {
            String value = System.getenv(name);
            if (value == null || value.isBlank()) {
                if (defaultValue == null) {
                    throw new IllegalArgumentException("Не задана переменная окружения " + name);
                }
                return defaultValue;
            }
            return value;
        }
    }

    public static void main(String[] args) throws InterruptedException {
        Config config = Config.fromEnv();
        if (!config.outputPrefix().matches("[a-zA-Z0-9_-]+")) {
            throw new IllegalArgumentException("Некорректный OUTPUT_PREFIX");
        }
        if (!config.guarantee().equals("exactly_once") && !config.guarantee().equals("at_least_once")) {
            throw new IllegalArgumentException("GUARANTEE должен быть exactly_once или at_least_once");
        }
        System.out.println("Запуск: " + config);

        Topology topology = buildTopology(config);
        System.out.println("Топология:\n" + topology.describe());
        KafkaStreams streams = new KafkaStreams(topology, streamsProperties(config));
        streams.setStateListener((newState, oldState) ->
                System.out.println("Состояние приложения: " + oldState + " -> " + newState));
        streams.setGlobalStateRestoreListener(new StateRestoreListener() {
            @Override
            public void onRestoreStart(TopicPartition partition, String store, long startOffset, long endOffset) {
                System.out.printf("Восстановление %s из %s: оффсеты %d..%d%n", store, partition, startOffset, endOffset);
            }

            @Override
            public void onBatchRestored(TopicPartition partition, String store, long batchEndOffset, long numRestored) {
            }

            @Override
            public void onRestoreEnd(TopicPartition partition, String store, long totalRestored) {
                System.out.printf("Восстановление %s из %s завершено: %d записей%n", store, partition, totalRestored);
            }
        });

        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            streams.close(Duration.ofSeconds(30));
            stopped.countDown();
        }));
        streams.start();
        stopped.await();
    }

    static Properties streamsProperties(Config config) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "transfers-" + config.outputPrefix());
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrap());
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG,
                config.guarantee().equals("exactly_once") ? StreamsConfig.EXACTLY_ONCE_V2 : StreamsConfig.AT_LEAST_ONCE);
        props.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 3);
        props.put(StreamsConfig.topicPrefix("min.insync.replicas"), 2);
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 1000);
        props.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0);
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1);
        return props;
    }

    static Topology buildTopology(Config config) {
        StreamsBuilder builder = new StreamsBuilder();
        builder.addStateStore(Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore(SEEN_STORE), Serdes.String(), Serdes.Long()));

        KStream<String, CheckedTransfer> checked = builder
                .stream(config.inputTopic(), Consumed.with(Serdes.String(), Serdes.String()))
                .process(() -> new Deduplicator(), SEEN_STORE);

        checked.filter((id, tx) -> tx.duplicate())
                .mapValues(CheckedTransfer::raw)
                .to(config.duplicatesTopic(), Produced.with(Serdes.String(), Serdes.String()));

        KStream<String, String> postings = checked.filter((id, tx) -> !tx.duplicate())
                .flatMap((id, tx) -> List.of(
                        KeyValue.pair(tx.debit(), id + " -" + tx.amount()),
                        KeyValue.pair(tx.credit(), id + " +" + tx.amount())));

        postings.to(config.ledgerTopic(), Produced.with(Serdes.String(), Serdes.String()));
        postings.groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
                .aggregate(() -> 0L,
                        (account, posting, balance) -> balance + Long.parseLong(posting.substring(posting.indexOf(' ') + 1)),
                        Materialized.<String, Long, KeyValueStore<org.apache.kafka.common.utils.Bytes, byte[]>>as(BALANCE_STORE)
                                .withKeySerde(Serdes.String()).withValueSerde(Serdes.Long()))
                .toStream()
                .mapValues(String::valueOf)
                .to(config.balancesTopic(), Produced.with(Serdes.String(), Serdes.String()));
        return builder.build();
    }

    private static final class Deduplicator implements Processor<String, String, String, CheckedTransfer> {
        private ProcessorContext<String, CheckedTransfer> context;
        private KeyValueStore<String, Long> seen;

        @Override
        public void init(ProcessorContext<String, CheckedTransfer> context) {
            this.context = context;
            this.seen = context.getStateStore(SEEN_STORE);
            context.schedule(Duration.ofMinutes(1), PunctuationType.WALL_CLOCK_TIME, now -> {
                try (KeyValueIterator<String, Long> entries = seen.all()) {
                    while (entries.hasNext()) {
                        KeyValue<String, Long> entry = entries.next();
                        if (now - entry.value >= SEEN_TTL_MS) seen.delete(entry.key);
                    }
                }
            });
        }

        @Override
        public void process(Record<String, String> record) {
            String[] fields = record.value().split(" ");
            if (record.key() == null || fields.length != 3) {
                throw new IllegalArgumentException("Некорректный перевод: " + record.key());
            }
            long amount = Long.parseLong(fields[2]);
            if (amount <= 0) throw new IllegalArgumentException("Неположительная сумма: " + record.key());
            long now = System.currentTimeMillis();
            Long firstSeen = seen.get(record.key());
            boolean duplicate = firstSeen != null && now - firstSeen < SEEN_TTL_MS;
            if (!duplicate) seen.put(record.key(), now);
            context.forward(record.withValue(new CheckedTransfer(
                    record.value(), fields[0], fields[1], amount, duplicate)));
        }
    }
}
