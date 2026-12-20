package ru.cu;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class TransferStreamsAppTest {
    @Test
    void deduplicatesAndUpdatesBothAccounts() {
        var config = new TransferStreamsApp.Config("unused:9092", "transfers", "test", "exactly_once");
        try (var driver = new TopologyTestDriver(
                TransferStreamsApp.buildTopology(config), TransferStreamsApp.streamsProperties(config))) {
            TestInputTopic<String, String> input = driver.createInputTopic(
                    "transfers", Serdes.String().serializer(), Serdes.String().serializer());
            TestOutputTopic<String, String> ledger = driver.createOutputTopic(
                    "test.ledger", Serdes.String().deserializer(), Serdes.String().deserializer());
            TestOutputTopic<String, String> balances = driver.createOutputTopic(
                    "test.balances", Serdes.String().deserializer(), Serdes.String().deserializer());
            TestOutputTopic<String, String> duplicates = driver.createOutputTopic(
                    "test.duplicates", Serdes.String().deserializer(), Serdes.String().deserializer());

            input.pipeInput("tx-00001", "cash a001 10");
            input.pipeInput("tx-00001", "cash a001 10");
            input.pipeInput("tx-00002", "a001 a002 3");

            assertEquals(List.of(
                    KeyValue.pair("cash", "tx-00001 -10"),
                    KeyValue.pair("a001", "tx-00001 +10"),
                    KeyValue.pair("a001", "tx-00002 -3"),
                    KeyValue.pair("a002", "tx-00002 +3")), ledger.readKeyValuesToList());
            assertEquals(List.of(KeyValue.pair("tx-00001", "cash a001 10")),
                    duplicates.readKeyValuesToList());
            assertEquals(List.of(
                    KeyValue.pair("cash", "-10"),
                    KeyValue.pair("a001", "10"),
                    KeyValue.pair("a001", "7"),
                    KeyValue.pair("a002", "3")), balances.readKeyValuesToList());
        }
    }
}
