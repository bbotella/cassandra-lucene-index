/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *         http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.stratio.cassandra.lucene.issues;

import static com.stratio.cassandra.lucene.builder.Builder.match;
import static com.stratio.cassandra.lucene.builder.Builder.stringMapper;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.List;

import com.datastax.driver.core.Row;
import com.stratio.cassandra.lucene.BaseTest;
import com.stratio.cassandra.lucene.util.CassandraUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A write that is older than data already on disk must not change the Lucene index (INS-46737).
 *
 * Replicas receive writes out of timestamp order all the time: hint replay, repair, slow
 * replicas.  Cassandra applies such a write to the memtable without reading the sstables, so
 * when the newer value has already been flushed the index sees only the older write.  These
 * tests reproduce that on a single node with {@code USING TIMESTAMP}: the newer write (ts 2000)
 * is flushed, then the older write (ts 1000) arrives.
 *
 * The base table always returns the newer value.  The index must agree with it.
 */
public class StaleWriteAfterFlushTest extends BaseTest {

    private static final long NEWER = 2000;
    private static final long OLDER = 1000;

    private CassandraUtils utils;

    @BeforeEach
    public void before() {
        utils = CassandraUtils.builder("stale_write")
                              .withPartitionKey("pk")
                              .withClusteringKey("ck")
                              .withColumn("pk", "text")
                              .withColumn("ck", "text")
                              .withColumn("voucher_template_code", "text", stringMapper())
                              .withColumn("voucher_status", "text", stringMapper())
                              .build()
                              .createKeyspace()
                              .createTable()
                              .createIndex();
        utils.execute("INSERT INTO %s (pk, ck, voucher_template_code, voucher_status) " +
                      "VALUES ('p1', 'c1', 't1', 'Allocated') USING TIMESTAMP %d",
                      utils.getQualifiedTable(), NEWER);
    }

    @AfterEach
    public void after() {
        CassandraUtils.dropKeyspaceIfNotNull(utils);
    }

    /** Fails on 4.1.10-1.0.5: the index is left with 'Not-Allocated'. */
    @Test
    public void staleFullRowInsertAfterFlush() {
        utils.flush();
        utils.execute("INSERT INTO %s (pk, ck, voucher_template_code, voucher_status) " +
                      "VALUES ('p1', 'c1', 't1', 'Not-Allocated') USING TIMESTAMP %d",
                      utils.getQualifiedTable(), OLDER);
        assertBaseTableHas("Allocated");
        assertIndexMatches("Allocated", 1);
        assertIndexMatches("Not-Allocated", 0);
    }

    /** Fails on 4.1.10-1.0.5: the index loses the row. */
    @Test
    public void stalePartitionDeleteAfterFlush() {
        utils.flush();
        utils.execute("DELETE FROM %s USING TIMESTAMP %d WHERE pk = 'p1'", utils.getQualifiedTable(), OLDER);
        assertBaseTableHas("Allocated");
        assertIndexMatches("Allocated", 1);
    }

    /** Fails on 4.1.10-1.0.5: the index loses the row. */
    @Test
    public void staleRangeDeleteAfterFlush() {
        utils.flush();
        utils.execute("DELETE FROM %s USING TIMESTAMP %d WHERE pk = 'p1' AND ck < 'c2'",
                      utils.getQualifiedTable(), OLDER);
        assertBaseTableHas("Allocated");
        assertIndexMatches("Allocated", 1);
    }

    /** Control: without the flush the memtable reconciles the writes.  Passes today. */
    @Test
    public void staleFullRowInsertWithoutFlush() {
        utils.execute("INSERT INTO %s (pk, ck, voucher_template_code, voucher_status) " +
                      "VALUES ('p1', 'c1', 't1', 'Not-Allocated') USING TIMESTAMP %d",
                      utils.getQualifiedTable(), OLDER);
        assertBaseTableHas("Allocated");
        assertIndexMatches("Allocated", 1);
        assertIndexMatches("Not-Allocated", 0);
    }

    /**
     * Control: a write that leaves out a mapped column makes the plugin read the row before
     * indexing it, so the index stays correct.  Passes today.
     */
    @Test
    public void stalePartialUpdateAfterFlush() {
        utils.flush();
        utils.execute("UPDATE %s USING TIMESTAMP %d SET voucher_status = 'Not-Allocated' " +
                      "WHERE pk = 'p1' AND ck = 'c1'", utils.getQualifiedTable(), OLDER);
        assertBaseTableHas("Allocated");
        assertIndexMatches("Allocated", 1);
        assertIndexMatches("Not-Allocated", 0);
    }

    /** Control: a row deletion carries no columns, so it also takes the read path.  Passes today. */
    @Test
    public void staleRowDeleteAfterFlush() {
        utils.flush();
        utils.execute("DELETE FROM %s USING TIMESTAMP %d WHERE pk = 'p1' AND ck = 'c1'",
                      utils.getQualifiedTable(), OLDER);
        assertBaseTableHas("Allocated");
        assertIndexMatches("Allocated", 1);
    }

    private void assertBaseTableHas(String status) {
        List<Row> rows = utils.execute("SELECT voucher_status FROM %s WHERE pk = 'p1' AND ck = 'c1'",
                                       utils.getQualifiedTable()).all();
        assertEquals(1, rows.size(), "base table rows");
        assertEquals(status, rows.get(0).getString("voucher_status"), "base table voucher_status");
    }

    private void assertIndexMatches(String status, int expected) {
        int actual = utils.filter(match("voucher_status", status)).refresh(true).count();
        assertEquals(expected, actual, "index matches for voucher_status = '" + status + "'");
    }
}
