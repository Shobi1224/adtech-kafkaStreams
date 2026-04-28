package com.adtech.streams;

import org.apache.kafka.streams.state.RocksDBConfigSetter;
import org.rocksdb.BlockBasedTableConfig;
import org.rocksdb.CompactionStyle;
import org.rocksdb.Options;
import org.rocksdb.TableFormatConfig;

import java.util.Map;


public class BoundedRocksDBConfig implements RocksDBConfigSetter {

    private static final long BLOCK_CACHE_BYTES  = 64L * 1024 * 1024;  // 64 MB
    private static final long WRITE_BUFFER_BYTES = 64L * 1024 * 1024;  // 64 MB

    @Override
    public void setConfig(String storeName, Options options, Map<String, Object> configs) {
        TableFormatConfig tableFormatConfig = options.tableFormatConfig();
        BlockBasedTableConfig tableConfig;

        if (tableFormatConfig instanceof BlockBasedTableConfig existingConfig) {
            tableConfig = existingConfig;
        } else {
            tableConfig = new BlockBasedTableConfig();
            options.setTableFormatConfig(tableConfig);
        }

        tableConfig.setBlockCacheSize(BLOCK_CACHE_BYTES);
        tableConfig.setCacheIndexAndFilterBlocks(true);
        options.setWriteBufferSize(WRITE_BUFFER_BYTES);
        options.setMaxWriteBufferNumber(2);
        options.setCompactionStyle(CompactionStyle.LEVEL);
    }

    @Override
    public void close(String storeName, Options options) {
        // Options lifecycle is managed by KStream - nothing to release here
    }
}
