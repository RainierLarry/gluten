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
package org.apache.gluten.execution

import org.apache.gluten.config.GlutenConfig

import org.apache.spark.sql.functions.desc
import org.apache.spark.sql.internal.SQLConf

// Temporary repro, not for merge: does EliminateLocalSort drop a user's SORT BY under a
// collect_list aggregate when a local sort sits above the aggregate?
class VeloxSortThroughAggregateReproSuite extends VeloxWholeStageTransformerSuite {
  override protected val resourcePath: String = "/tpch-data-parquet"
  override protected val fileFormat: String = "parquet"

  override def beforeAll(): Unit = {
    super.beforeAll()
    // One file, rows in descending ts order, so without a sort each list arrives newest first.
    spark
      .range(0, 1000)
      .selectExpr("id % 10 AS user", "id AS ts", "concat('p', id) AS page")
      .orderBy(desc("ts"))
      .coalesce(1)
      .write
      .saveAsTable("repro_events")
    spark
      .range(0, 10)
      .selectExpr("id AS user", "concat('c', id) AS country")
      .write
      .saveAsTable("repro_users")
  }

  override def afterAll(): Unit = {
    Seq("repro_events", "repro_users").foreach(t => spark.sql(s"DROP TABLE IF EXISTS $t"))
    super.afterAll()
  }

  private val pagesByUser =
    """
      |SELECT user, collect_list(page) AS pages
      |FROM (SELECT * FROM repro_events DISTRIBUTE BY user SORT BY user, ts)
      |GROUP BY user
      |""".stripMargin

  private val joinQuery =
    s"""
       |SELECT a.user, a.pages, b.country
       |FROM ($pagesByUser) a JOIN repro_users b ON a.user = b.user
       |""".stripMargin

  private val windowQuery =
    s"""
       |SELECT user, pages, row_number() OVER (PARTITION BY user ORDER BY size(pages)) AS rn
       |FROM ($pagesByUser)
       |""".stripMargin

  private def check(name: String, query: String, confs: (String, String)*): Unit = {
    for (reportOrdering <- Seq(true, false); adaptive <- Seq(false, true)) {
      withSQLConf(
        (confs ++ Seq(
          "spark.gluten.sql.columnar.streamingAggregate.reportOrdering" -> reportOrdering.toString,
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
          SQLConf.SHUFFLE_PARTITIONS.key -> "3",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString
        )): _*) {
        val df = spark.sql(query)
        val rows = df.collect()
        val plan = df.queryExecution.executedPlan
        val unordered = rows.filter {
          r =>
            val ts = r.getSeq[String](1).map(_.stripPrefix("p").toLong)
            ts != ts.sorted
        }
        // scalastyle:off println
        println(
          s"REPRO $name reportOrdering=$reportOrdering adaptive=$adaptive: " +
            s"${unordered.length} of ${rows.length} lists out of ts order, " +
            s"e.g. ${unordered.headOption.map(_.getSeq[String](1).take(4))}\n$plan")
        // scalastyle:on println
        assert(rows.length == 10)
        assert(unordered.isEmpty, s"lists out of ts order\n$plan")
      }
    }
  }

  test("repro: sort merge join over collect_list keeps the user's sort") {
    check(
      "join",
      joinQuery,
      GlutenConfig.COLUMNAR_FORCE_SHUFFLED_HASH_JOIN_ENABLED.key -> "false")
  }

  test("repro: window over collect_list keeps the user's sort") {
    check("window", windowQuery)
  }
}
