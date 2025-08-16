package com.jpmc.midascore;

import com.jpmc.midascore.entity.Incentive;
import com.jpmc.midascore.entity.TransactionRecord;
import com.jpmc.midascore.entity.UserRecord;
import com.jpmc.midascore.foundation.Transaction;
import com.jpmc.midascore.repository.TransactionRecordRepository;
import com.jpmc.midascore.repository.UserRepository;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;

import java.time.LocalDateTime;
import java.util.Optional;

@Service
public class KafkaTransactionListener {

    @Autowired
    private UserRepository userRepository;

    @Autowired
    private TransactionRecordRepository transactionRecordRepository;

    private final RestTemplate restTemplate = new RestTemplate();

    private static final String INCENTIVE_URL = "http://localhost:8080/incentive";

    @KafkaListener(topics = "${general.kafka-topic}", groupId = "midas-group")
    public void listen(Transaction transaction) {
        Optional<UserRecord> senderOpt = userRepository.findById(transaction.getSenderId());
        Optional<UserRecord> recipientOpt = userRepository.findById(transaction.getRecipientId());

        if (senderOpt.isPresent() && recipientOpt.isPresent()) {
            UserRecord sender = senderOpt.get();
            UserRecord recipient = recipientOpt.get();

            float amount = transaction.getAmount();
            if (sender.getBalance() >= amount) {
                // Deduct from sender
                sender.setBalance(sender.getBalance() - amount);

                // Call Incentive API
                Incentive incentive = restTemplate.postForObject(INCENTIVE_URL, transaction, Incentive.class);
                float incentiveAmount = (incentive != null) ? incentive.getAmount() : 0f;

                // Update balances
                sender.setBalance(sender.getBalance() - amount);
                recipient.setBalance(recipient.getBalance() + amount + incentiveAmount);

                // Save updated balances
                userRepository.save(sender);
                userRepository.save(recipient);

                // Save transaction record
                TransactionRecord record = new TransactionRecord(sender, recipient, amount, incentiveAmount, LocalDateTime.now());
                transactionRecordRepository.save(record);

                System.out.println("✅ Transaction completed: " + transaction);
                System.out.println("💰 Incentive given: " + incentiveAmount);
            } else {
                System.out.println("❌ Transaction rejected: insufficient balance");
            }
        } else {
            System.out.println("❌ Transaction rejected: sender or recipient not found");
        }
    }
}