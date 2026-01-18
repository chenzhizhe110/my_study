package com.chen.reactor;

import org.reactivestreams.Subscription;

import reactor.core.publisher.BaseSubscriber;
// 参考 https://projectreactor.io/docs/core/release/reference/coreFeatures/simple-ways-to-create-a-flux-or-mono-and-subscribe-to-it.html
public class SampleSubscriber<T> extends BaseSubscriber<T> {

	@Override
	public void hookOnSubscribe(Subscription subscription) {
		System.out.println("Subscribed");
		request(1);
	}

	@Override
	public void hookOnNext(T value) {
		System.out.println("Sample Subscriber value:"+value);
		request(1);
	}


}