/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.gluten.config

import org.apache.gluten.backendsapi.BackendsApiManager

import org.apache.spark.sql.GlutenQueryTest
import org.apache.spark.sql.test.SharedSparkSession

class GlutenArmTuningConfigSuite extends GlutenQueryTest with SharedSparkSession {
  test("batch hash-build store preserves duplicate joins nulls strings and decimals") {
    if (BackendsApiManager.getBackendName != "velox") {
      cancel("Batch hash-build store is specific to the Velox backend")
    }
    val query = """
                  |SELECT /*+ SHUFFLE_HASH(r) */ l.id, r.s, r.v
                  |FROM range(72) l LEFT JOIN (
                  |  SELECT id % 19 AS k,
                  |         CASE WHEN id % 7 = 0 THEN NULL
                  |              ELSE concat('long-build-value-', CAST(id AS STRING)) END AS s,
                  |         CAST(id / 3.0 AS DECIMAL(28, 4)) AS v
                  |  FROM range(129)
                  |) r ON l.id % 23 = r.k
                  |""".stripMargin
    val expected = withSQLConf("spark.gluten.enabled" -> "false") {
      sql(query).collect().toSeq
    }
    Seq("false", "true").foreach {
      enabled =>
        withSQLConf(
          "spark.gluten.enabled" -> "true",
          "spark.sql.adaptive.enabled" -> "false",
          "spark.gluten.sql.columnar.backend.velox.hashBuild.batchStore.enabled" -> enabled
        ) {
          checkAnswer(sql(query), expected)
        }
    }
  }

  test("hash-build batch store reaches the native session configuration") {
    val key = "spark.gluten.sql.columnar.backend.velox.hashBuild.batchStore.enabled"
    val native = GlutenConfig.getNativeSessionConf("velox", Map(key -> "true"))
    assert(native(key) == "true")
  }
}
