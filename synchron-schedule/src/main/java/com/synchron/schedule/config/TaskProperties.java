package com.synchron.schedule.config;


import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

import java.util.List;

/** 固定商品任务的配置；不再让接口填写任意表和字段。 */

@Data
@Configuration
@ConfigurationProperties(prefix = "synchron.task")
public class TaskProperties {

    /** 要同步的库名。对应 yml 里的 synchron.task.database，没配就用 synchron_demo。 */
    private String database = "synchron_demo";

    /** 要同步的表名。对应 synchron.task.table-name，没配就用 t_product。 */
    private String tableName = "t_product";

    /** 主键列名。对应 synchron.task.primary-key，没配就用 id。 */
    private String primaryKey = "id";

    /**
     * 要同步哪几个字段。
     * 对应 synchron.task.fields，没配就用这 5 个。
     * 这 5 个必须和 ES 索引 synchron-product 的 mapping 对齐，多一个少一个都会出问题。
     *
     * 说明：这里写的是全限定名 java.util.List，没用 import。
     * 如果想改短，可以在文件顶部加一句 import java.util.List;，然后把这两处 java.util.List 改成 List。
     */
    private List<String> fields = java.util.List.of("id", "name", "price", "status", "updated_at");

    /** 商品数据最终写到哪个 ES 索引。对应 synchron.task.target-index，没配就用 synchron-product。 */
    private String targetIndex = "synchron-product";

    /**
     * 源库（MySQL）里的时间按哪个时区理解。对应 synchron.task.source-time-zone。
     *
     * 为什么需要它：
     *   我们表里 updated_at 是 DATETIME 类型，这种类型本身不带时区信息，
     *   只有一串年月日时分秒。Debezium 读到这串数字，不知道它是上海时间还是 UTC 时间，
     *   默认会按 UTC 处理，结果就偏了 8 小时。
     *   这个值会被传给 Debezium 的 database.connectionTimeZone 参数，
     *   让它知道"这串数字是上海时间"，才能正确换算。
     *
     * 能填什么：必须是标准时区名（IANA 时区名），比如 Asia/Shanghai、UTC、America/New_York。
     *   填个 A 这种不存在的名字，Debezium 会报错，不会默默忽略。
     */
    private String sourceTimeZone = "Asia/Shanghai";
}
