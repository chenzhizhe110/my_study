package com.chen;

import reactor.core.publisher.Flux;

import static com.chen.reactor.core_demo.*;

/**
 * Hello world!
 *
 */
public class App 
{
    public static void main( String[] args )
    {
        thread3();
//        Flux.range(1, 7)
////                .log() //日志   onNext(1~7)
//                .filter(i -> i > 3) //挑出>3的元素
////                .log() //onNext(4~7)
//                .map(i -> "haha-" + i)
//                .log()  // onNext(haha-4 ~ 7)
//                .subscribe(System.out::println);

    }

















    //        Flux.just(1, 2, 0, 4)
//                .map(i -> "100 / " + i + " = " + (100 / i))
//                .onErrorResume(err -> hahaha(err))
//                .subscribe(v -> System.out.println("v = " + v),
//                        err -> System.out.println("err = " + err),
//                        () -> System.out.println("流结束"));


//                Flux.just(1, 2, 0, 4)
//                .map(i -> "100 / " + i + " = " + (100 / i))
//                .onErrorResume(err -> Flux.error(new BusinessException(err.getMessage()+"：炸了")))


//        Flux.just(1, 2, 0, 4)
//                .map(i -> "100 / " + i + " = " + (100 / i))
//                .onErrorMap(err-> new BusinessException(err.getMessage()+": 又炸了..."))
//                .subscribe(v -> System.out.println("v = " + v),
//                        err -> System.out.println("err = " + err),
//                        () -> System.out.println("流结束"));

//        Flux.just(1, 2, 3, 4)
//                .map(i -> "100 / " + i + " = " + (100 / i))
//                .doOnError(err -> {
//                    System.out.println("err已被记录 = " + err);
//                })
//                .doFinally(signalType -> {
//                    System.out.println("流信号："+signalType);
//                })
//                .subscribe(v -> System.out.println("v = " + v),
//                        err -> System.out.println("err = " + err),
//                        () -> System.out.println("流结束"));







}
