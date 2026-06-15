package com.example.poc.resequencer;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class PocResequencerApplication {
    public static void main(String[] args) {
        SpringApplication.run(PocResequencerApplication.class, args);
    }
}
