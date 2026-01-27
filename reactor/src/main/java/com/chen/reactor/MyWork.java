package com.chen.reactor;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.Arrays;

public class MyWork {


    public static void main(String[] args) {

        flow1_2();

    }

    private static void flow1_2() {
        // 模拟 flow_1 输入
        Flux<String> flow_1 = Flux.just(
                "{\"text\": \"15 - 5 - 3 = 7.\", ",
                "\"isText\": true}"
        );

// 获取结果
        Flux<String> flow_2 = flow_1
                .collect(StringBuilder::new, StringBuilder::append) // 合并所有字符串片段
                .flatMapMany(sb -> {
                    String fullJson = sb.toString();
                    try {
                        // 使用 Jackson 解析 JSON
                        ObjectMapper mapper = new ObjectMapper();
                        JsonNode node = mapper.readTree(fullJson);

                        // 提取字段
                        String text = node.path("text").asText("");
                        boolean isText = node.path("isText").asBoolean(false);

                        // 条件判断
                        if (isText && "15 - 5 - 3 = 7.".equals(text)) {
                            return Flux.just("回答正确");
                        } else {
                            return Flux.just("回答错误");
                        }
                    } catch (JsonProcessingException e) {
                        return Flux.just("JSON解析错误: " + e.getMessage());
                    }
                });

        flow_2.subscribe(System.out::println); // 输出: 回答正确
    }


//    特性	flatMap             	    flatMapMany
//    适用对象‌	Mono 和 Flux	       专用于 Mono（Flux 无此操作符）
//    转换逻辑‌	1:1 映射为 Publisher	     1:N 映射为 Publisher
//    输出类型‌	自动扁平化为 Flux/Mono	强制将 Mono 输出转为 Flux
//    典型场景‌	单元素异步转换	将集合/流从     Mono 中展开
//    核心差异：flatMap 保持输入/输出数量一致，flatMapMany 实现 1→N 的展开操作

    //示例1：flatMap（1:1转换）
    public static void flatMap(){
        // 将字符串转为长度（同步操作）
        Mono.just("hello")
                .flatMap(s -> Mono.just(s.length()))
                .subscribe(len -> System.out.println(len));  // 输出: 5

      // 异步请求（如HTTP调用）
//        Mono.just(userId)
//                .flatMap(id -> userRepository.findById(id))  // 返回Mono<User>
//                .subscribe(user -> System.out.println(user.getName()));

    }


    public static void flatMapMany() {
        // 将List展开为独立元素
                Mono.just(Arrays.asList("A", "B", "C"))
                        .flatMapMany(Flux::fromIterable)
                        .subscribe(item -> System.out.println(item));
        // 输出: A → B → C

        // 从Mono中提取流式数据
                Mono.just("hello")
                        .flatMapMany(s -> Flux.fromArray(s.split("")))
                        .subscribe(c ->System.out.println(c));
        // 输出: h → e → l → l → o
            }



}
