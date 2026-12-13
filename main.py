import threading
import time
import os
from concurrent.futures import ThreadPoolExecutor

# Module 1: Account Structure & Module 2: Per-Account Mutex Locks
class BankAccount:
    def __init__(self, account_id, initial_balance):
        self.account_id = account_id
        self.balance = initial_balance
        self.lock = threading.Lock()  # Individual lock to prevent race conditions

class BankingTransactionSystem:
    def __init__(self, log_file="transaction_wal.log"):
        self.accounts = {}
        self.log_file = log_file
        self.log_lock = threading.Lock()  # Dedicated lock to prevent interleaved log lines

    def create_account(self, account_id, initial_balance):
        self.accounts[account_id] = BankAccount(account_id, initial_balance)

    # Module 4: Write-Ahead Logging (WAL)
    def write_log(self, entry):
        with self.log_lock:
            with open(self.log_file, "a") as f:
                f.write(f"{entry}\n")
                f.flush()

    # Module 3: Deadlock Prevention (Ordered Locking) & Atomic Transfer
    def transfer(self, tx_id, from_id, to_id, amount, force_crash=False):
        if from_id == to_id or from_id not in self.accounts or to_id not in self.accounts:
            return False

        # Sort account IDs before locking to eliminate circular wait (deadlocks)
        first_id, second_id = sorted([from_id, to_id])
        first_acc = self.accounts[first_id]
        second_acc = self.accounts[second_id]

        with first_acc.lock:
            with second_acc.lock:
                sender = self.accounts[from_id]
                receiver = self.accounts[to_id]

                if sender.balance < amount:
                    self.write_log(f"ABORT|{tx_id}|INSUFFICIENT_FUNDS")
                    return False

                # Log intent before modifying balances
                self.write_log(f"BEGIN|{tx_id}|{from_id}|{to_id}|{amount}")

                # Debit sender
                sender.balance -= amount

                # Simulate mid-transaction system failure for crash recovery testing
                if force_crash:
                    raise RuntimeError(f"Simulated crash during {tx_id}")

                # Credit receiver
                receiver.balance += amount
                self.write_log(f"COMMIT|{tx_id}")
                return True

    # Module 5: Crash Recovery & Automatic Rollback
    def recover_from_crash(self):
        if not os.path.exists(self.log_file):
            return

        begun_tx = {}
        committed_tx = set()

        with open(self.log_file, "r") as f:
            for line in f:
                parts = line.strip().split("|")
                if parts[0] == "BEGIN":
                    begun_tx[parts[1]] = (parts[2], parts[3], float(parts[4]))
                elif parts[0] == "COMMIT":
                    committed_tx.add(parts[1])

        # Undo any transaction that started but never committed
        for tx_id, (from_id, to_id, amount) in begun_tx.items():
            if tx_id not in committed_tx:
                self.accounts[from_id].balance += amount
                self.write_log(f"ROLLBACK|{tx_id}|RESTORED_{amount}_TO_{from_id}")

# Execution & Validation
if __name__ == "__main__":
    if os.path.exists("transaction_wal.log"):
        os.remove("transaction_wal.log")

    bank = BankingTransactionSystem()
    bank.create_account("ACC101", 1000.0)
    bank.create_account("ACC102", 1000.0)

    # Concurrent execution using Thread Pool
    with ThreadPoolExecutor(max_workers=4) as executor:
        executor.submit(bank.transfer, "TX01", "ACC101", "ACC102", 200.0)
        executor.submit(bank.transfer, "TX02", "ACC102", "ACC101", 150.0)
        try:
            bank.transfer("TX03", "ACC101", "ACC102", 300.0, force_crash=True)
        except RuntimeError:
            pass

    # Recover uncommitted transaction TX03
    bank.recover_from_crash()

    print("Final ACC101 Balance:", bank.accounts["ACC101"].balance)
    print("Final ACC102 Balance:", bank.accounts["ACC102"].balance)
