package com.creditcard.operations;

import org.springframework.boot.SpringApplication;

public class TestCreditcardTransactionsOperationsApplication {

	public static void main(String[] args) {
		SpringApplication.from(CreditcardTransactionsOperationsApplication::main).with(TestcontainersConfiguration.class).run(args);
	}

}
