package com.tss.bank_account_service.repository;

import org.springframework.data.jpa.repository.JpaRepository;

import com.tss.bank_account_service.entity.Account;

public interface AccountRepository extends JpaRepository<Account, Long> {
}
