package com.capstone.bank.model;

import java.io.Serializable;

public class Account implements Serializable {
    /**
	 * 
	 */
	private static final long serialVersionUID = 1L;
	private long accountNumber;
    private long customerId;
    private String accountType;
    private String branch;

    public Account() {}

    public Account(long accountNumber, long customerId, String accountType, String branch) {
        this.accountNumber = accountNumber;
        this.customerId = customerId;
        this.accountType = accountType;
        this.branch = branch;
    }

    public long getAccountNumber() { return accountNumber; }
    public long getCustomerId() { return customerId; }
    public String getAccountType() { return accountType; }
    public String getBranch() { return branch; }

    public void setAccountNumber(long accountNumber) { this.accountNumber = accountNumber; }
    public void setCustomerId(long customerId) { this.customerId = customerId; }
    public void setAccountType(String accountType) { this.accountType = accountType; }
    public void setBranch(String branch) { this.branch = branch; }

    @Override
    public String toString() {
        return "Account{" +
                "accountNumber=" + accountNumber +
                ", customerId=" + customerId +
                ", accountType='" + accountType + '\'' +
                ", branch='" + branch + '\'' +
                '}';
    }
}
