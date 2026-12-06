package com.synchron.schedule.config;


import org.springframework.context.annotation.*;
import org.mybatis.spring.annotation.MapperScan;
/** local 模式才连接管理库和扫描 Mapper；离线看骨架时不需要 MySQL。 */
@Configuration
@Profile("local")
@MapperScan("com.synchron.schedule.mapper")
public class MybatisConfig { }
