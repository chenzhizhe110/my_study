package com.chen.reactor;

import org.reactivestreams.Subscription;
import reactor.core.publisher.BaseSubscriber;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

public class core_demo {

   //3.1 线程和调度器  https://projectreactor.io/docs/core/release/reference/coreFeatures/schedulers.html
   //  Schedulers.immediate()  没有执行上下文
    // Schedulers.single()  一个可重用的单线程
    // Schedulers.elastic()  无界弹性线程池
    // Schedulers.boundedElastic() 有界弹性线程池

    public static void thread(){
        final Mono<String> mono = Mono.just("hello ");//这Mono<String>是通过线程组装的main
        Thread t = new Thread(() -> mono
                .map(msg -> msg + "thread ")
                .log()
                .subscribe(v ->   //但是，它已在线程中订阅Thread-0。
                        System.out.println(v + Thread.currentThread().getName()) //因此，`on`map和onNext回调函数实际上都在 `on` 中运行。Thread-0

                )
        );
        t.start();
        try {
            t.join();
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

   //为发布者准备一个新的线程调度器
    public  static  void thread2(){
        Scheduler s = Schedulers.newParallel("parallel-scheduler", 4); //	创建一个新的Scheduler由四个Thread实例支持的数据库。
        final Flux<String> flux = Flux
                .range(1, 2)
                .map(i -> 10 + i)
                .publishOn(s)
                .log()
                .map(i -> "value " + i);

        new Thread(() -> flux.subscribe(System.out::println)).start();
    }

    // 为订阅者准备一个新的线程调度器
    public static  void  thread3(){
        Scheduler s = Schedulers.newParallel("parallel-scheduler", 4);
        final Flux<String> flux = Flux
                .range(1, 2)
                .map(i -> 10 + i)
                .subscribeOn(s)
                .log()
                .map(i -> "value " + i);

        new Thread(() -> flux.subscribe(System.out::println)).start(); //这个匿名线程是最初进行订阅的Thread地方，但会立即将其转移到四个调度线程之一。subscribeOn

    }



    //以编程方式创建序列
    //2.1 generate
   // https://projectreactor.io/docs/core/release/reference/coreFeatures/programmatically-creating-sequence.html
    // 同步generate 这适用于同步和逐个发射
    public static  void generate(){
        Flux<String> flux = Flux.generate(
                () -> 0,//我们设定初始状态值为 0
                (state, sink) -> {
                    sink.next("3 x " + state + " = " + 3*state);
                    if (state == 10) sink.complete(); //	我们还用它来决定何时停止
                    return state + 1;   	//我们返回一个新的状态，该状态将在下一次调用中使用（除非序列在此次调用中终止
                });
        flux.log().subscribe();
    }


  public static void  generate2(){
      Flux<String> flux = Flux.generate(
              AtomicLong::new, //	同样，我们生成一个可变对象作为状态。
              (state, sink) -> {
                  long i = state.getAndIncrement();
                  sink.next("3 x " + i + " = " + 3*i);
                  if (i == 10) sink.complete();
                  return state;  //	我们将同一个实例作为新状态返回。
              }, (state) -> System.out.println("state: " + state)); //我们看到最后一个状态值（11）是此 lambda 函数的输出Consumer。

      flux.log().subscribe();
  }

    //2.2 create
    //create是一种更高级的程序化创建方式，Flux适用于每轮多次发射，甚至可以从多个线程发射。
    public static void create(){
        Flux<String> bridge = Flux.create(sink -> {
            MyEventProcessor<String> processor = new MyEventProcessor(sink);
            for(int i=0;i<10;i++){
                processor.online("张:"+i+"上线了！");
            }

        });
        bridge.log().subscribe();
    }

    //2.2  异步和多线程
    public static  void create1(){
        //官方示例:
        MyEventProcessor myEventProcessor=new MyEventProcessor<String>();

        Flux<String> bridge = Flux.create(sink -> {
            myEventProcessor.register(  //所有这些操作都是在程序myEventProcessor执行时异步完成的。
                    new MyEventListener<String>() { //	MyEventListenerAPI桥接器

                        public void onDataChunk(List<String> chunk) {
                            for(String s : chunk) {
                                sink.next(s); //	块中的每个元素都成为中的一个元素Flux
                            }
                        }

                        public void processComplete() {
                            sink.complete();  //该processComplete事件被翻译成onComplete。
                        }
                    });
        });
        bridge.log().subscribe();
        myEventProcessor.generateFlow();
    }

      //2.3 异步但单线程
    public static  void create2(){
        //官方示例:
        MyEventProcessor myEventProcessor=new MyEventProcessor<String>();

        Flux<String> bridge = Flux.push(sink -> {
            myEventProcessor.register(  //所有这些操作都是在程序myEventProcessor执行时异步完成的。
                    new MyEventListener<String>() { //	MyEventListenerAPI桥接器

                        public void onDataChunk(List<String> chunk) {
                            for(String s : chunk) {
                                sink.next(s); //	next事件通过单个监听线程推送到接收器
                            }
                        }

                        public void processComplete() {
                            sink.complete();  //该processComplete事件被翻译成onComplete。
                        }
                    });
        });
        bridge.log().subscribe();
        myEventProcessor.generateFlow();
    }


   //2.4 handle 对流的数据进行处理
    public static void handle(){
        Flux<String> alphabet = Flux.just(-1, 30, 13, 9, 20)
                .handle((i, sink) -> {
                    String letter = alphabet(i);
                    if (letter != null)
                        sink.next(letter);
                });

        alphabet.subscribe(System.out::println);
    }


    public static String alphabet(int letterNumber) {
        if (letterNumber < 1 || letterNumber > 26) {
            return null;
        }
        int letterIndexAscii = 'A' + letterNumber - 1;
        return "" + (char) letterIndexAscii;
    }



    //1. 创建 Flux 或 Mono 并订阅它的简单方法
    // https://projectreactor.io/docs/core/release/reference/coreFeatures/simple-ways-to-create-a-flux-or-mono-and-subscribe-to-it.html
    //以下为订阅的用法
    public  static  void  subscribe_01(){
        Flux<Integer> ints = Flux.range(1, 3);
        ints.subscribe();
    }

    public   static  void  subscribe_02(){
        Flux<Integer> ints = Flux.range(1, 3);
        ints.subscribe(System.out::println);
    }

    public static void subscribe_03(){
        Flux<Integer> ints = Flux.range(1, 4)
                .map(i -> {
                    if (i <= 3) return i;
                    throw new RuntimeException("Got to 4");
                });
        ints.subscribe(i -> System.out.println(i),
                error -> System.err.println("Error: " + error));
    }



   public static void subscribe_04() {
        Flux<Integer> ints = Flux.range(1, 4);
        ints.subscribe(i -> System.out.println(i),
                error -> System.err.println("Error " + error),
                () -> System.out.println("Done"));
    }

    public static void subscribe_05() {
        SampleSubscriber<Integer> ss = new SampleSubscriber<Integer>();
        Flux<Integer> ints = Flux.range(1, 4);
        ints.subscribe(ss);
    }

    public static void subscribe_06() {
        Flux.range(1, 10)
                .doOnRequest(r -> System.out.println("request of " + r))
                .subscribe(new BaseSubscriber<Integer>() {

                    @Override
                    public void hookOnSubscribe(Subscription subscription) {
                        request(10);
                    }

                    @Override
                    public void hookOnNext(Integer integer) {
                        System.out.println("Cancelling after having received " + integer);
                        cancel();
                    }
                });
    }


    //1.2关于反压和重塑请求的方法
    //缓冲区的用法
    public  static void buffer()  {
        Flux.range(1,100)
                .buffer(3)//表示一次最多输出3个元素，如果最后一次只有一个，则只输出一个
                .subscribe(v-> System.out.println("类型 "+v.getClass()+ "v :"+v));

    }

    //限流
    public   static void limit()  {
        Flux.range(1,100)
                .log()
                .limitRate(10)  //一次取10个元素。当算子检测到 75% 的预取请求已完成时，它会从上游重新请求 75% 的预取数据。
                .subscribe();


    }

}
