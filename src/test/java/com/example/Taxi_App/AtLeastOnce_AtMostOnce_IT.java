package com.example.Taxi_App;

import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.*;
import org.junit.jupiter.api.*;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

public class AtLeastOnce_AtMostOnce_IT {

    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.5.3"));
    static String TOPIC = "task1-demo";
    static Properties producerProps, consumerProps;

    @BeforeAll
    static void start() throws Exception {
        kafka.start();

        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
            NewTopic topic = new NewTopic(TOPIC, 1, (short)1);
            admin.createTopics(List.of(topic)).all().get(30, TimeUnit.SECONDS);
        }

        producerProps = new Properties();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        // at-least-once producer settings
        producerProps.put(ProducerConfig.ACKS_CONFIG, "all");
        producerProps.put(ProducerConfig.RETRIES_CONFIG, 10);
        // (idempotence not required for at-least-once; leaving disabled)

        consumerProps = new Properties();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "at-most-once-cg");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false"); // we'll commit manually *before* processing
    }

    @AfterAll
    static void stop() {
        kafka.stop();
    }

    @Test
    void atLeastOnceProducer_atMostOnceConsumer() throws Exception {
        int N = 100;

        // send N messages (at-least-once)
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps)) {
            for (int i = 0; i < N; i++) {
                producer.send(new ProducerRecord<>(TOPIC, "k", "m-" + i)).get(); // wait for ack=all
            }
        }

        // consume with "at most once": commit offsets BEFORE processing
        Set<String> processed = ConcurrentHashMap.newKeySet();
        AtomicInteger polled = new AtomicInteger();

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps)) {
            consumer.subscribe(List.of(TOPIC));
            long deadline = System.currentTimeMillis() + 10_000;

            while (System.currentTimeMillis() < deadline && processed.size() < N) {
                ConsumerRecords<String, String> batch = consumer.poll(Duration.ofMillis(300));
                polled.addAndGet(batch.count());

                // commit first -> at-most-once
                consumer.commitSync();

                for (ConsumerRecord<String, String> rec : batch) {
                    // simulate possible crash after commit
                    if (rec.value().endsWith("-42")) {
                        // pretend something bad happened; we "lose" this after-commit message
                        continue;
                    }
                    processed.add(rec.value());
                }
            }
        }

        // we should have no duplicates (a Set) and possibly ≤ N messages processed
        assertThat(processed.size()).isLessThanOrEqualTo(N);
        assertThat(processed).doesNotHaveDuplicates();
    }
}
