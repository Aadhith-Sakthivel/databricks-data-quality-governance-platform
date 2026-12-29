"""Writes four daily deliveries of synthetic data with known faults.

Every fault is counted in manifest.json, so tests can compare what was planted with what was caught.
All names, emails and identity numbers are invented.
"""

from __future__ import annotations

import csv
import json
import random
import shutil
from collections import Counter
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

from dqgov.config import GeneratorConfig

FIRST = ["Aria", "Bram", "Chloe", "Dev", "Elif", "Farid", "Greta", "Hiro", "Isla", "Jonas", "Kavya", "Liam"]
LAST = ["Aldin", "Berg", "Costa", "Dekker", "Evans", "Fischer", "Goh", "Haddad", "Iyer", "Jansen", "Khan"]
COUNTRIES = {"SG": "SGD", "AE": "AED", "DE": "EUR", "NL": "EUR", "IE": "EUR"}
SEGMENTS = ["RETAIL", "PREMIUM", "SME"]
CHANNELS = ["CARD", "TRANSFER", "ATM", "ONLINE"]
CUSTOMER = ["customer_id", "full_name", "email", "phone", "national_id", "country", "segment",
            "created_at", "updated_at"]  # fmt: skip
ACCOUNT = ["account_id", "customer_id", "currency", "status", "credit_limit", "opened_on", "closed_on",
           "updated_at"]  # fmt: skip
TRANSACTION = ["transaction_id", "account_id", "amount", "currency", "channel", "event_at", "posted_at"]
EARLY_ACCOUNT = "A900000001"  # its transactions arrive one day before the account does


class SourceGenerator:
    def __init__(self, cfg: GeneratorConfig, landing_path: str | Path):
        self.cfg, self.root = cfg, Path(landing_path)
        self.rng = random.Random(cfg.seed)
        self.customers: dict[str, dict] = {}  # accepted customers only, so faults do not cascade
        self.accounts: dict[str, dict] = {}
        self.sent: list[dict] = []
        self.next_id = Counter()

    def run(self) -> dict:
        manifest = {}
        for index, day in enumerate(self.cfg.business_dates):
            planted: Counter = Counter()
            folder = self.root / f"batch_date={day}"
            data = {
                "customers": self._customers(index, date.fromisoformat(day), planted),
                "accounts": self._accounts(index, date.fromisoformat(day), planted),
                "transactions": self._transactions(index, date.fromisoformat(day), planted),
            }
            self._write(folder, data)
            manifest[day] = {"records": {k: len(v) for k, v in data.items()}, "planted": dict(planted)}
        self._truncate_last_delivery()
        (self.root / "manifest.json").write_text(json.dumps(manifest, indent=2))
        return manifest

    # -- helpers ---------------------------------------------------------------------
    def _new_id(self, prefix: str, width: int) -> str:
        self.next_id[prefix] += 1
        return f"{prefix}{self.next_id[prefix]:0{width}d}"

    def _moment(self, day: date) -> datetime:
        return datetime.combine(day, datetime.min.time()) + timedelta(seconds=self.rng.randrange(28800, 86000))

    @staticmethod
    def _spoil(rows: list[dict], faults: list[tuple[str, int, dict]], planted: Counter, start: int) -> list[dict]:
        """Applies each fault to its own rows, so one record never has two faults. Returns spoiled rows."""
        position, spoiled = start, []
        for name, count, change in faults:
            for row in rows[position : position + count]:
                row.update({k: v(row) if callable(v) else v for k, v in change.items()})
                spoiled.append(row)
            planted[name] += count
            position += count
        if position > len(rows):
            raise ValueError("Not enough rows for the planted faults")
        return spoiled

    # -- datasets --------------------------------------------------------------------
    def _customers(self, index: int, day: date, planted: Counter) -> list[dict]:
        rng, new = self.rng, self.cfg.customers if index == 0 else self.cfg.customers // 20
        rows = []
        for _ in range(new):
            cid, country = self._new_id("C", 8), rng.choice(list(COUNTRIES))
            first, last = rng.choice(FIRST), rng.choice(LAST)
            rows.append({
                "customer_id": cid, "full_name": f"{first} {last}",
                "email": f"{first}.{last}.{cid[-5:]}@example.com".lower(),
                "phone": f"+000 555 {rng.randrange(10**6):06d}", "national_id": f"SYN{rng.randrange(10**8):08d}",
                "country": country, "segment": rng.choice(SEGMENTS),
                "created_at": self._moment(day - timedelta(days=rng.randrange(30, 2000))),
                "updated_at": self._moment(day),
            })  # fmt: skip
        n = max(2, new // 200)
        bad = self._spoil(rows, [
            ("CUS_NAME_PRESENT", n, {"full_name": "  "}),
            ("CUS_ID_FORMAT", n, {"customer_id": lambda r: "X" + r["customer_id"][2:]}),
            ("CUS_COUNTRY", n, {"country": "ZZ"}),
            ("CUS_DATES_ORDER", n, {"created_at": lambda r: r["updated_at"] + timedelta(days=9)}),
        ], planted, 0)  # fmt: skip
        self._spoil(rows, [("CUS_EMAIL_FORMAT", 2 * n, {"email": "not-an-email"})], planted, len(bad))
        rejected = {id(r) for r in bad}
        good = [r for r in rows if id(r) not in rejected]
        if index:  # existing customers whose segment changed
            contactable = sorted(c for c, r in self.customers.items() if "@" in r["email"])
            for cid in rng.sample(contactable, new // 2):
                changed = self.customers[cid] | {
                    "segment": rng.choice(SEGMENTS),
                    "updated_at": self._moment(day),
                }
                rows.append(changed)
                good.append(changed)
        self.customers |= {r["customer_id"]: r for r in good}
        rows += [dict(r) for r in good[-n:]]
        planted["CUS_UNIQUE"] += n
        return rows

    def _accounts(self, index: int, day: date, planted: Counter) -> list[dict]:
        rng, new = self.rng, self.cfg.accounts if index == 0 else self.cfg.accounts // 20
        owners = sorted(self.customers)
        # On the third day the core system resends old data: the content is valid but stale.
        changed_on = day - timedelta(days=2) if index == 2 else day
        planted["ACC_FRESH"] += int(index == 2)
        rows = []
        for i in range(new):
            owner = rng.choice(owners)
            opened = day - timedelta(days=rng.randrange(20, 1500))
            closed = opened + timedelta(days=10) if rng.random() < 0.03 else None
            early = index == 2 and i == new - 1
            rows.append({
                "account_id": EARLY_ACCOUNT if early else self._new_id("A", 9), "customer_id": owner,
                "currency": COUNTRIES[self.customers[owner]["country"]],
                "status": "CLOSED" if closed else "OPEN", "credit_limit": Decimal(rng.randrange(5, 500) * 100),
                "opened_on": opened, "closed_on": closed, "updated_at": self._moment(changed_on),
            })  # fmt: skip
        n = max(2, new // 200)
        bad = self._spoil(rows, [
            ("ACC_CURRENCY_PRESENT", n, {"currency": ""}),
            ("ACC_LIMIT_RANGE", n, {"credit_limit": Decimal("-100.00")}),
            ("ACC_CUSTOMER_KNOWN", n, {"customer_id": lambda r: "C99" + r["customer_id"][3:]}),
            ("ACC_DATES_ORDER", n, {"status": "CLOSED", "closed_on": lambda r: r["opened_on"] - timedelta(days=5)}),
        ], planted, 0)  # fmt: skip
        self._spoil(rows, [("ACC_CLOSED_STATUS", n, {"status": "CLOSED", "closed_on": None})], planted, len(bad))
        good = rows[len(bad) :]
        self.accounts |= {r["account_id"]: r for r in good}
        rows += [dict(r) for r in good[n : 2 * n]]  # after the rows with a warning
        planted["ACC_UNIQUE"] += n
        return rows

    def _transactions(self, index: int, day: date, planted: Counter) -> list[dict]:
        rng = self.rng
        pool = sorted(self.accounts)
        rows = []
        for _ in range(self.cfg.daily_transactions):
            account, posted = self.accounts[rng.choice(pool)], self._moment(day)
            rows.append({
                "transaction_id": self._new_id("T", 10), "account_id": account["account_id"],
                "amount": Decimal(rng.randrange(100, 500000)) / 100, "currency": account["currency"],
                "channel": rng.choice(CHANNELS), "event_at": posted - timedelta(minutes=rng.randrange(0, 400)),
                "posted_at": posted,
            })  # fmt: skip
        n = max(2, self.cfg.daily_transactions // 1000)
        bad = self._spoil(rows, [
            ("TXN_AMOUNT_PRESENT", n, {"amount": ""}),
            ("TXN_AMOUNT_READABLE", n, {"amount": "12,5O"}),
            ("TXN_AMOUNT_RANGE", 2 * n, {"amount": lambda r: -r["amount"]}),
            ("TXN_CURRENCY", n, {"currency": "XXX"}),
            ("TXN_DATES_ORDER", n, {"event_at": lambda r: r["posted_at"] + timedelta(hours=3)}),
            ("TXN_ACCOUNT_KNOWN", n, {"account_id": lambda r: "A8" + r["account_id"][2:]}),
        ], planted, 0)  # fmt: skip
        start = len(bad)
        self._spoil(rows, [("TXN_CHANNEL", n, {"channel": "FAX"})], planted, start)
        if index == 1:  # arrive before their account, held today and released tomorrow
            self._spoil(rows, [("TXN_EARLY", 5, {"account_id": EARLY_ACCOUNT})], planted, start + n)
        good = rows[start + n + 5 :]
        repeats = [dict(r) for r in good[-n:]]
        planted["TXN_UNIQUE"] += n
        if self.sent:  # yesterday's records sent again
            repeats += [dict(r) for r in self.sent[:n]]
            planted["TXN_UNIQUE"] += n
        self.sent = good
        return rows + repeats

    # -- files -----------------------------------------------------------------------
    def _write(self, folder: Path, data: dict[str, list[dict]]) -> None:
        folder.mkdir(parents=True, exist_ok=True)
        control: dict[str, dict] = {}
        layout = {"customers": CUSTOMER, "accounts": ACCOUNT, "transactions": TRANSACTION}
        for name, rows in data.items():
            with (folder / f"{name}.csv").open("w", newline="", encoding="utf-8") as handle:
                writer = csv.writer(handle, lineterminator="\n")
                writer.writerow(["record_no", *layout[name]])
                for number, row in enumerate(rows, 1):
                    writer.writerow([number, *("" if row[c] is None else row[c] for c in layout[name])])
            control[name] = {"records": len(rows)}
        amounts = [r["amount"] for r in data["transactions"] if isinstance(r["amount"], Decimal)]
        control["transactions"]["amount_total"] = str(sum(amounts, Decimal(0)))
        (folder / "control.json").write_text(json.dumps(control, indent=2))

    def _truncate_last_delivery(self) -> None:
        """The last transaction file is cut off in transfer. The full file waits in the redelivery folder."""
        day = self.cfg.business_dates[-1]
        file = self.root / f"batch_date={day}" / "transactions.csv"
        spare = self.root / "redelivery"
        spare.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(file, spare / f"transactions_{day}.csv")
        lines = file.read_text(encoding="utf-8").splitlines(keepends=True)
        file.write_text("".join(lines[: int(len(lines) * 0.7)]), encoding="utf-8")


def accept_redelivery(landing_path: str | Path, day: str) -> None:
    """The source sends the full file again, replacing the damaged one."""
    root = Path(landing_path)
    shutil.copyfile(root / "redelivery" / f"transactions_{day}.csv", root / f"batch_date={day}" / "transactions.csv")
