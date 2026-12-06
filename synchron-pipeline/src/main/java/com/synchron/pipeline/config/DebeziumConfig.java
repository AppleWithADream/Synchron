package com.synchron.pipeline.config;

import com.synchron.model.dto.TaskDTO;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;
import java.nio.file.Path;
import java.util.Properties;
import java.util.regex.Pattern;

/** 只组装采集配置；不会自动启动引擎，也不会创建索引或连接 MySQL。 */

@Configuration
public class DebeziumConfig {
    @Value("${synchron.source.host:127.0.0.1}") private String host;
    @Value("${synchron.source.port:3306}") private int port;
    @Value("${SYNCHRON_CDC_USERNAME:}") private String username;
    @Value("${SYNCHRON_CDC_PASSWORD:}") private String password;
    @Value("${synchron.pipeline.storage-directory:.local/pipeline/task-1}")
    private String storageDirectory;

    /** 根据固定任务定义组装 Debezium 的 MySQL 采集参数。 */
    public Properties createProperties(TaskDTO task) {
        // 建一张空参数表；Debezium 引擎启动时就要这一份 Properties
        Properties p = new Properties();

        // 引擎名，只是日志和内部标识用，不是 ES 索引名
        p.setProperty("name", "synchron-product");

        // 指定用哪个连接器：MySQL 专用。这一行决定“怎么读 MySQL、怎么读 binlog”
        p.setProperty("connector.class", "io.debezium.connector.mysql.MySqlConnector");

        // 连 MySQL 的地址，来自 application.yml 的 synchron.source.host，默认 127.0.0.1（你本机，不是虚拟机）
        p.setProperty("database.hostname", host);

        // 连 MySQL 的端口，默认 3306
        p.setProperty("database.port", String.valueOf(port));

        // 采集账号，来自环境变量 SYNCHRON_CDC_USERNAME，源码里不写死
        p.setProperty("database.user", username);

        // 采集账号密码，来自环境变量 SYNCHRON_CDC_PASSWORD
        p.setProperty("database.password", password);

        // Debezium 要伪装成一台“从库”来读 binlog，必须有一个自己的编号；
        // 你 MySQL 主库的 server_id 是 1，这里给假从库用 5401，两个不能撞
        p.setProperty("database.server.id", "5401");

        // 事件主题前缀，不用 Kafka 时只用于事件元数据和内部命名
        p.setProperty("topic.prefix", "synchron-product");

        // 只监听 synchron_demo 这一个库；
        // Pattern.quote 是为了把库名当成“普通文字”而不是正则（生成 \Qsynchron_demo\E）
        p.setProperty("database.include.list", Pattern.quote(task.getDatabase()));

        // 只监听 synchron_demo.t_product 这一张表；库名和表名之间用点号
        p.setProperty("table.include.list", Pattern.quote(task.getDatabase() + "." + task.getTableName()));

        // 【最关键的一行】首次启动先做一次全量快照（把现有 5 条商品读出来），
        // 做完自动接上增量 binlog。这就是“不用自己写全量代码、不用自造版本号”的全部原因
        p.setProperty("snapshot.mode", "initial");

        // DECIMAL 字段按字符串输出，不转 double，精度一点不丢；
        // 11.10 出来还是 "11.10"，正好对上 ES 里 price 的 keyword 类型
        p.setProperty("decimal.handling.mode", "string");

        // 这一行是给 JDBC 驱动用的：连接 MySQL 时用哪个时区
        p.setProperty("driver.connectionTimeZone", task.getSourceTimeZone());


        // 不输出表结构变更（DDL）事件，这一版用不上
        p.setProperty("include.schema.changes", "false");

        // 【卖点位点】位点存到本地文件，不存数据库、不进 Kafka
        p.setProperty("offset.storage", "org.apache.kafka.connect.storage.FileOffsetBackingStore");

        // 里面记的是“读到 binlog 哪个文件、哪个位置”，重启靠它续上
        p.setProperty("offset.storage.file.filename", Path.of(storageDirectory, "offsets.dat").toString());

        // 表结构历史也存本地文件，引擎靠它判断自己认不认识当前表结构
        p.setProperty("schema.history.internal", "io.debezium.storage.file.history.FileSchemaHistory");

        // 表结构历史文件路径：...\schema-history.dat
        p.setProperty("schema.history.internal.file.filename", Path.of(storageDirectory, "schema-history.dat").toString());

        // 位点多久往磁盘刷一次：2000 毫秒。刷太勤伤盘，太慢崩溃时丢的进度多
        p.setProperty("offset.flush.interval.ms", "2000");

        // 【卖点顺序】只用 1 个线程处理事件，多线程会把顺序打乱
        p.setProperty("record.processing.threads", "1");

        // 【卖点顺序】强制按事件到达顺序处理，保证“先改后删”不会颠倒成“先删后改”
        p.setProperty("record.processing.order", "ORDERED");

        // 把这 21 项交出去，引擎拿着它启动
        return p;
    }

}
