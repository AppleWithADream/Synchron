package com.synchron.pipeline.engine;

import com.synchron.common.exception.BizException;
import com.synchron.model.vo.ProductVO;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

/**
 * 商品事件转换器。
 *
 * 这个类只干一件事：把 Debezium 给的一条事件，按字段拆出来，塞进一个 ProductVO 对象。
 * 它不写 ES、不碰数据库、不判断该不该写，写不写由 ChangeConsumer 决定。
 *
 * 支持的三种事件：
 *   r = 首次全量快照读到的行
 *   c = 新增一行
 *   u = 修改一行
 * 不支持的：d = 删除。删除不需要五个字段，只需要一个 id，交给 ChangeConsumer 单独处理。
 */

@Component
public class DocConverter {
    /**
     * 源表 DATETIME 列代表的业务时区。
     * 我们的 t_product.updated_at 是 DATETIME 类型，这种类型不带时区，只有一串年月日时分秒。
     * 项目约定这串数字是上海本地时间，所以这里固定用 Asia/Shanghai。
     *
     * ZoneId 是 java.time 里表示"时区"的类，值必须写标准时区名，Asia/Shanghai 就是标准时区名。
     */
    private static final ZoneId SOURCE_TIME_ZONE = ZoneId.of("Asia/Shanghai");

    /**
     * 把一条事件转换成商品对象。
     *
     * 参数 record 类型是 SourceRecord，是 Debezium 交给我们的原始事件对象。
     * 返回值 ProductVO，是我们自己定义的商品对象，只有 5 个字段。
     *
     * 这个方法可能抛三种异常：
     *   事件为空或 value 不是 Struct  -> 400
     *   op 是 d（删除）             -> 400，让上层自己去删
     *   after 为空                   -> 400，没有数据没法转
     */
    public ProductVO convert(SourceRecord record) {
        // 第一道检查：事件对象本身不能为空，而且它的 value() 必须真的是 Struct 类型。
        //
        // 为什么要检查 record 是不是 null：
        //   SourceRecord 是外部传进来的对象，先挡掉空值，后面才不会空指针。
        //
        // 为什么 value() 的类型要检查：
        //   value() 的签名返回 Object，Java 里没有任何地方声明它一定是 Struct。
        //   是 Debezium 这个引擎在实际运行时往里面塞 Struct 对象，靠的是它的实现约定，不是类型系统保证的。
        //   所以要自己确认一遍，转之前先看是不是 Struct，不是就报 400。
        //
        // instanceof Struct value 是 Java 16 引入的写法，含义是：
        //   如果 record.value() 的实际类型是 Struct，就把它转成 Struct，并且直接起名叫 value。
        //   等价的旧写法是先写 if (record.value() instanceof Struct) 判断，再单独写一行 Struct value = (Struct) record.value()。
        if (record == null || !(record.value() instanceof Struct value)) {
            throw new BizException(400, "商品事件内容为空或格式不正确");
        }

        // op 是事件类型，String 类型，取值只有四个：r / c / u / d。r=快照读（首次全量逐行扫表，最后一条的 source.snapshot 是 "last"）、c=新增、u=更新、d=删除
        // 它存在事件 value 这个 Struct 的 "op" 字段里。
        String op = value.getString("op");

        // ── 第 ① 段：这条事件有没有资格转成商品 ──────────────────────────────
        if ("d".equals(op)) {
            throw new BizException(400, "删除事件由变更消费者单独处理");
        }

        // after 是"这次变化之后的整行数据"，Struct 类型，里面就是商品的 5 个字段。
        // 四种 op 下 after 的情况：
        //   r / c：有 after，没有 before（新出现的行，没有"之前"）
        //   u：after 和 before 都有
        //   d：after 是 null（行已经没了，取不到"之后"）
        // 走到这里前面已经拦过一类，剩下的正常都应该有 after。
        Struct after = value.getStruct("after");

        // ── 第 ② 段：after 拿不到的时候怎么办 ────────────────────────────────
        if (after == null) {
            throw new BizException(400, "事件缺少 after 内容，无法转换成商品对象");
        }

        // 造一个空的商品对象，然后逐个字段塞值。
        ProductVO product = new ProductVO();

        // id：商品主键。
        // 数据库里是 BIGINT，Debezium 读出来是 Long（包装类型）。
        // ProductVO 里 id 声明的是 String，所以要用 String.valueOf 把 Long 转成字符串。
        // 为什么不用 after.getString("id")：
        //   因为 id 在事件里的实际类型是 Long，不是 String，对 Long 调 getString 会因为类型不匹配报错。
        product.setId(String.valueOf(after.get("id")));

        // name：商品名。数据库是 VARCHAR，Debezium 读出来就是 String，可以直接 getString。
        product.setName(after.getString("name"));

        // price：商品价格。数据库是 DECIMAL(10,2)。
        // 我们在 DebeziumConfig 里配了 decimal.handling.mode = string，
        // 所以 Debezium 把 DECIMAL 直接给成字符串 "11.10"，精度不丢，也不用转 double。
        product.setPrice(after.getString("price"));

        // status：商品状态。数据库是 INT，Debezium 读出来是 Integer（包装类型）。
        // after.get("status") 返回的是 Object，要强转成 Integer 才能塞进 ProductVO 的 Integer 字段。
        // 这里不能写 int，因为 ProductVO 里 status 声明的是 Integer。
        product.setStatus((Integer) after.get("status"));

        // updated_at：商品最后修改时间。这一字段最麻烦，单独抽一个方法处理，下面详细讲。
        product.setUpdatedAt(convertUpdatedAt(after));

        return product;
    }

    /**
     * 把 updated_at 从"毫秒或微秒数字"转成"带上海时区偏移的时间字符串"。
     *
     * 为什么这一列要特殊处理：
     *   我们的 updated_at 是 DATETIME 类型，这种类型在数据库里只有一串年月日时分秒，不带任何时区信息。
     *   Debezium 读到这种不带时区的值，处理规则是"一律当成 UTC"，把它换算成一个数字（毫秒或微秒）。
     *   于是 MySQL 里写的上海时间 2026-11-14 20:47:16，被 Debezium 当成 UTC 20:47:16，
     *   算出来的数字对应的是 UTC 的 20:47，而真实时刻应该是 UTC 的 12:47（上海 20:47）。
     *   差了整 8 小时。
     *
     * 这个方法的做法：
     *   第一步：把那个数字按 UTC 还原成"原来那串年月日时分秒"，得到 2026-14-14 20:47:16 这句话本身。
     *   第二步：把这串字面值重新声明成"上海时间"，得到 2026-11-14 20:47:16 +08:00。
     *   第三步：格式化成一个字符串，例如 "2026-11-14T20:47:16+08:00"。
     *
     * 最后这个字符串和 MySQL 里看到的字面值完全一致，一眼就能对上，不需要心算时差。
     */
    private String convertUpdatedAt(Struct after) {

        // 先确认这条事件里真的有 updated_at 这个字段。
        // after.schema() 是这条事件的"字段描述表"，可以查每个字段叫什么、什么类型。
        // field("updated_at") 返回 Field 对象，字段不存在时返回 null。
        // 为什么要单独查：如果表结构被别人改了、删了这一列，这里能立刻报 400，
        // 而不是走到后面拿到一个 null 然后静默给出一个错的时间。
        Field field = after.schema().field("updated_at");
        if (field == null) {
            throw new BizException(400, "事件缺少 updated_at 字段");
        }

        // 取出这个字段的实际值。返回类型是 Object，因为 Debezium 每种类型的 Java 类都不一样。
        Object rawValue = after.get("updated_at");

        // 时间值是数字，但可能被包成 Integer、Long 等不同的数字类，所以不写死 Long，而是检查它"是不是 Number"。
        // instanceof Number number 是 Java 16 的写法：是 Number 就转成 Number 并且起名 number。
        // 不是数字就直接 400，避免后面强转炸掉。
        if (!(rawValue instanceof Number number)) {
            throw new BizException(400, "updated_at 不是预期的时间数字");
        }

        // 取这个字段的"逻辑类型名"。
        // 逻辑类型名是 Debezium 在字段描述里写的一个标识，用来说明"这个数字到底代表什么"。
        // 同样是数字，逻辑类型不同，单位就不同：
        //   io.debezium.time.Timestamp       -> 毫秒
        //   org.apache.kafka.connect.data.Timestamp -> 毫秒（Kafka Connect 自己的写法）
        //   io.debezium.time.MicroTimestamp  -> 微秒
        Schema timeSchema = field.schema();
        String logicalType = timeSchema.name();

        // localDateTime 用来装"还原出来的那串年月日时分秒"，暂时不带时区。
        LocalDateTime localDateTime;

        // 情况一：毫秒。普通 DATETIME（不带精度）和 DATETIME(3) 都属于这一档。
        // 做法：把数字按"毫秒时间戳"还原，并且明确按 UTC 解读，
        //       这样得到的就是原来那串字面值，比如 2026-11-14 20:47:16。
        if ("io.debezium.time.Timestamp".equals(logicalType)
            || "org.apache.kafka.connect.data.Timestamp".equals(logicalType)) {
            localDateTime = LocalDateTime.ofInstant(
                Instant.ofEpochMilli(number.longValue()),   // 毫秒数字 -> 时间点
                ZoneOffset.UTC                              // 按 UTC 取字面值，还原成原始的年月日时分秒
            );

            // 情况二：微秒。DATETIME(4) 到 DATETIME(6) 用微秒，数值比毫秒大 1000 倍，当成毫秒会算出一个离谱的年份。
        } else if ("io.debezium.time.MicroTimestamp".equals(logicalType)) {
            // 微秒数字不能直接交给 Java 的毫秒接口，要自己拆成"秒 + 剩余微秒"两段。
            long micros = number.longValue();

            // floorDiv 是"向下取整的除法"：把总微秒除以 1000000 得到整秒数。
            // 为什么不用普通除号 / ：Python 里负数除法会向下取整，但 Java 的 / 是向零取整，
            // 遇到负数会算错，所以 java.time 官方配套就是 floorDiv 和 floorMod 这一对。
            long seconds = Math.floorDiv(micros, 1_000_000L);

            // floorMod 是"取余数，结果永远是非负数"：得到不够一整秒的那些微秒。
            // 1_000_000L 里的下划线只是数字分隔符，等于 1000000，L 表示它是 long 类型。写这个是为了让人一眼数清位数。
            long remainingMicros = Math.floorMod(micros, 1_000_000L);

            // Instant.ofEpochSecond(秒, 纳秒) 要求第二段是纳秒，所以把剩余微秒再乘 1000 换成纳秒。
            Instant instant = Instant.ofEpochSecond(seconds, remainingMicros * 1_000L);

            // 同样按 UTC 还原成原始字面值。
            localDateTime = LocalDateTime.ofInstant(instant, ZoneOffset.UTC);

            // 情况三：认不出来的逻辑类型。不能猜，猜错就是错 8 小时甚至错几十年，直接报 400。
        } else {
            throw new BizException(400, "无法识别 updated_at 的 Debezium 时间类型");
        }

        // 到这里 localDateTime 里装的是"原来那串字面值"，但不带时区，比如 2026-11-14T20:47:16。
        // 下一步按项目约定，把这串字面值当上海本地时间来解释。
        // atZone 的含义：LocalDateTime 本身没有时区，atZone 是"指定它属于哪个时区"，返回带时区的 ZonedDateTime。
        // toOffsetDateTime 再转成"带偏移量的时间"，即 2026-11-14T20:47:16+08:00，这里的 +08:00 就是上海的偏移。
        OffsetDateTime shanghaiDateTime = localDateTime.atZone(SOURCE_TIME_ZONE).toOffsetDateTime();

        // 格式化成一个标准字符串，输出形如 "2026-11-14T20:47:16+08:00"。
        // ISO_OFFSET_DATE_TIME 是 java.time 自带的标准格式，ES 的 strict_date_optional_time 认这个格式。
        return DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(shanghaiDateTime);
    }
}
