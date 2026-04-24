package com.nyctaxi.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.HeadBucketRequest;
import software.amazon.awssdk.services.s3.model.CreateBucketRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

import jakarta.annotation.PostConstruct;

import java.io.File;
import java.net.URI;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.UUID;

@Component
public class ParquetS3Writer {

    private static final String SCHEMA_JSON = """
            {
              "type":"record","name":"Trip","namespace":"com.nyctaxi",
              "fields":[
                {"name":"key","type":["null","string"],"default":null},
                {"name":"fare","type":["null","double"],"default":null},
                {"name":"pickup_datetime","type":["null","string"],"default":null},
                {"name":"pickup_lon","type":["null","double"],"default":null},
                {"name":"pickup_lat","type":["null","double"],"default":null},
                {"name":"dropoff_lon","type":["null","double"],"default":null},
                {"name":"dropoff_lat","type":["null","double"],"default":null},
                {"name":"passengers","type":["null","int"],"default":null}
              ]
            }
            """;

    private final Schema schema = new Schema.Parser().parse(SCHEMA_JSON);

    @Value("${app.s3.endpoint}")
    private String endpoint;
    @Value("${app.s3.region}")
    private String region;
    @Value("${app.s3.bucket}")
    private String bucket;
    @Value("${app.s3.raw-prefix}")
    private String prefix;

    private S3Client s3;

    @PostConstruct
    void init() {
        s3 = S3Client.builder()
                .endpointOverride(URI.create(endpoint))
                .region(Region.of(region))
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create("test", "test")))
                .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
                .build();

        try {
            s3.headBucket(HeadBucketRequest.builder().bucket(bucket).build());
        } catch (Exception e) {
            s3.createBucket(CreateBucketRequest.builder().bucket(bucket).build());
        }
    }

    public void write(List<JsonNode> rows, Instant batchTime) throws Exception {
        ZonedDateTime z = batchTime.atZone(ZoneOffset.UTC);
        String key = String.format("%s/year=%d/month=%02d/day=%02d/part-%s.parquet",
                prefix, z.getYear(), z.getMonthValue(), z.getDayOfMonth(), UUID.randomUUID());

        File tmp = File.createTempFile("trips-", ".parquet");
        tmp.delete();
        Path out = new Path(tmp.getAbsolutePath());

        try (ParquetWriter<GenericRecord> writer = AvroParquetWriter.<GenericRecord>builder(out)
                .withSchema(schema)
                .withCompressionCodec(CompressionCodecName.SNAPPY)
                .withConf(new Configuration())
                .build()) {

            for (JsonNode r : rows) {
                GenericRecord rec = new GenericData.Record(schema);
                rec.put("key", text(r, "key"));
                rec.put("fare", dbl(r, "fare"));
                rec.put("pickup_datetime", text(r, "pickup_datetime"));
                rec.put("pickup_lon", dbl(r, "pickup_lon"));
                rec.put("pickup_lat", dbl(r, "pickup_lat"));
                rec.put("dropoff_lon", dbl(r, "dropoff_lon"));
                rec.put("dropoff_lat", dbl(r, "dropoff_lat"));
                rec.put("passengers", intg(r, "passengers"));
                writer.write(rec);
            }
        }

        s3.putObject(PutObjectRequest.builder().bucket(bucket).key(key).build(),
                RequestBody.fromFile(tmp));
        tmp.delete();
        System.out.printf("Wrote %d rows -> s3://%s/%s%n", rows.size(), bucket, key);
    }

    private String text(JsonNode n, String f) {
        return n.hasNonNull(f) ? n.get(f).asText() : null;
    }

    private Double dbl(JsonNode n, String f) {
        return n.hasNonNull(f) ? n.get(f).asDouble() : null;
    }

    private Integer intg(JsonNode n, String f) {
        return n.hasNonNull(f) ? n.get(f).asInt() : null;
    }
}
