package com.nyctaxi.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class TripConsumer {

    private final ObjectMapper mapper = new ObjectMapper();
    private final ParquetS3Writer writer;
    private final TripFilter filter;
    private final List<JsonNode> buffer = new ArrayList<>();
    private long firstReceivedAt = 0L;

    private final AtomicLong accepted = new AtomicLong();
    private final AtomicLong rejected = new AtomicLong();

    @Value("${app.batch.max-records:10000}")
    private int maxRecords;
    @Value("${app.batch.max-millis:60000}")
    private long maxMillis;

    public TripConsumer(ParquetS3Writer writer, TripFilter filter) {
        this.writer = writer;
        this.filter = filter;
    }

    @KafkaListener(topics = "${app.topic}",  groupId = "trip-consumer")
    public void onMessage(ConsumerRecord<String, String> record, Acknowledgment ack) throws Exception {
        JsonNode node = mapper.readTree(record.value());

        if (!filter.accept(node)) {
            long r = rejected.incrementAndGet();
            if (r % 5000 == 0) System.out.printf("Filter: %d rejected so far%n", r);
            ack.acknowledge();
            return;
        }

        if (buffer.isEmpty()) firstReceivedAt = System.currentTimeMillis();
        buffer.add(node);
        accepted.incrementAndGet();

        boolean sizeReached = buffer.size() >= maxRecords;
        boolean timeReached = (System.currentTimeMillis() - firstReceivedAt) >= maxMillis;
        if (sizeReached || timeReached) {
            flush();
            ack.acknowledge();
        }
    }

    private void flush() throws Exception {
        if (buffer.isEmpty()) return;
        writer.write(new ArrayList<>(buffer), Instant.now());
        System.out.printf("Batch flushed. Totals: accepted=%d, rejected=%d%n",
                accepted.get(), rejected.get());
        buffer.clear();
        firstReceivedAt = 0L;
    }
}
