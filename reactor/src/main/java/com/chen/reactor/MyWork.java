package com.chen.reactor;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.*;

public class MyWork {


    public static void main(String[] args) {

        collection_6();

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
                        .subscribe(System.out::println);
        // 输出: A → B → C

        // 从Mono中提取流式数据
                Mono.just("hello")
                        .flatMapMany(s -> Flux.fromArray(s.split("")))
                        .subscribe(System.out::println);
        // 输出: h → e → l → l → o
            }



       public static  void collection_1(){
           Flux<String> flux = Flux.just("apple", "banana", "cherry");
           Mono<List<String>> collected = flux.collectList();
           collected.subscribe(System.out::println);
          // 输出: [apple, banana, cherry]
       }

    public static  void collection_2(){
        Flux<String> flux = Flux.just("apple1", "banana1", "cherry1");
        Mono<StringBuilder> collect = flux.collect(StringBuilder::new, StringBuilder::append);
        Mono<StringBuilder> stringBuilderMono = collect.flatMap(x -> Mono.just(x.append("chen")));
        stringBuilderMono.subscribe(System.out::println);
        // 输出: apple1banana1cherry1chen
    }

    public static  void collection_3(){
        Flux<String> flux = Flux.just("apple2", "banana2", "cherry2");
        Mono<StringBuilder> collect = flux.collect(StringBuilder::new, StringBuilder::append);
        Flux<StringBuilder> chen = collect.flatMapMany(x -> Flux.just(x.append("chen")));
        chen.subscribe(System.out::println);
        // 输出: apple2banana2cherry3chen
    }

    public static  void collection_4(){
        Flux<String> flux = Flux.just("banana", "apple_chenZhiZhe", "cherry");
        Mono<List<String>> sorted = flux.collectSortedList();
        sorted.subscribe(list -> System.out.println(list));
         // 输出: [apple_chenZhiZhe, banana, cherry]

        // 使用自定义排序
                Mono<List<String>> sortedByLength = flux.collectSortedList(Comparator.comparing(String::length));
                sortedByLength.subscribe(list -> System.out.println(list));
        // 输出: [banana, cherry, apple_chenZhiZhe] (按长度排序)

    }

    public static  void collection_5(){
        Flux<String> flux = Flux.just("apple", "banana", "cherry");
        Mono<Map<String, Integer>> map = flux.collectMap(
                s -> s,           // 键生成函数
                s -> s.length()   // 值生成函数
        );
        map.subscribe(m -> System.out.println(m));
       // 输出: {apple=5, banana=6, cherry=6}
    }



    public static  void collection_6(){
        Flux<String> flux = Flux.just("apple", "banana", "cherry", "apricot");
        Mono<Map<String, Collection<String>>> multiMap = flux.collectMultimap(
                s -> s.substring(0, 1),  // 键生成函数（首字母）
                s -> s                   // 值生成函数
        );
        multiMap.subscribe(m -> System.out.println(m));
      // 输出: {a=[apple, apricot], b=[banana], c=[cherry]}

    }

}
