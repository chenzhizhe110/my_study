package com.chen.reactor;

import reactor.core.publisher.FluxSink;

import java.util.Arrays;
import java.util.List;

public class MyEventProcessor<T>  {

    private MyEventListener<String> myEventListener;
    private FluxSink<T> fluxSink;

    public MyEventProcessor(){

    }
    public void register(MyEventListener<String> myEventListener){
        this.myEventListener=myEventListener;
    }

    public  MyEventProcessor( FluxSink<T> fluxSink){
        this.fluxSink=fluxSink;
    }

    public void online(T t){
        fluxSink.next(t);
        System.out.println("online:"+t);
    }


    public void generateFlow(){
        // new Thread(()->{
             for(int i=0;i<10;i++){
                 myEventListener.onDataChunk(Arrays.asList(String.valueOf(i),"chenzhizhe_"+i));
             }
             myEventListener.processComplete();
        // }).start();
    }

}
