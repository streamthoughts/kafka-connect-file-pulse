/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright (c) StreamThoughts
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.streamthoughts.kafka.connect.filepulse.fs.reader.parquet;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.streamthoughts.kafka.connect.filepulse.data.TypedStruct;
import io.streamthoughts.kafka.connect.filepulse.fs.reader.IteratorManager;
import io.streamthoughts.kafka.connect.filepulse.reader.FileInputIterator;
import io.streamthoughts.kafka.connect.filepulse.source.FileRecord;
import io.streamthoughts.kafka.connect.filepulse.source.LocalFileObjectMeta;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/**
 * Checks that the compression libraries on the classpath work with the Parquet version in use.
 */
class ParquetCompressionCodecTest {

    private static final int NUM_RECORDS = 1_000;

    private static final MessageType SCHEMA = MessageTypeParser.parseMessageType(
            "message test { required int32 id; required binary name (UTF8); }");

    @TempDir
    File tempDir;

    @ParameterizedTest
    @EnumSource(value = CompressionCodecName.class, names = {"UNCOMPRESSED", "SNAPPY", "GZIP", "ZSTD", "LZ4_RAW"})
    void should_read_records_given_compressed_parquet_file(final CompressionCodecName codec) throws IOException {
        final File file = new File(tempDir, codec + ".parquet");
        writeParquetFile(file, codec);

        int count = 0;
        try (FileInputIterator<FileRecord<TypedStruct>> iterator = new ParquetFileInputIterator(
                new LocalFileObjectMeta(file), new IteratorManager(), new FileInputStream(file))) {
            while (iterator.hasNext()) {
                for (FileRecord<TypedStruct> record : iterator.next()) {
                    assertEquals("name-" + count, record.value().getString("name"));
                    count++;
                }
            }
        }
        assertEquals(NUM_RECORDS, count);
    }

    private static void writeParquetFile(final File file, final CompressionCodecName codec) throws IOException {
        final SimpleGroupFactory factory = new SimpleGroupFactory(SCHEMA);
        try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new Path(file.toURI()))
                .withType(SCHEMA)
                .withCompressionCodec(codec)
                .build()) {
            for (int i = 0; i < NUM_RECORDS; i++) {
                writer.write(factory.newGroup().append("id", i).append("name", "name-" + i));
            }
        }
    }
}
