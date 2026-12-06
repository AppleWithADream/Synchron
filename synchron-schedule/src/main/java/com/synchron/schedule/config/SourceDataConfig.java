package com.synchron.schedule.config;


import org.springframework.context.annotation.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
/** 固定商品源库的读取连接；管理库 Mapper 仍使用 spring.datasource。 */
@Configuration
@Profile("local")
public class SourceDataConfig {
    /** 创建读取商品源库的 JDBC 工具。 */
    @Bean("sourceJdbcTemplate")
    public JdbcTemplate sourceJdbcTemplate(
            @Value("${SYNCHRON_SOURCE_JDBC_URL:jdbc:mysql://127.0.0.1:3306/synchron_demo?connectionTimeZone=Asia/Shanghai&connectTimeout=3000&socketTimeout=5000}") String url,
            @Value("${SYNCHRON_SOURCE_USERNAME:}") String username,
            @Value("${SYNCHRON_SOURCE_PASSWORD:}") String password) {
        DriverManagerDataSource source = new DriverManagerDataSource();
        source.setUrl(url); source.setUsername(username); source.setPassword(password);
        JdbcTemplate jdbc = new JdbcTemplate(source);
        jdbc.setQueryTimeout(5);
        return jdbc;
    }
}
