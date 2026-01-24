package com.chen.webflux.conf;

import io.minio.MinioClient;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class MinIoConfig {


    @Bean
    public MinioClient minioClient() {
       return MinioClient.builder()
                .endpoint("http://119.29.153.173:9198")
                .credentials("chenZhiZhe", "pushu_chenzhizhe_09")
                .build();
    }




}
