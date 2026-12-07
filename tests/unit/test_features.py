import fakeredis
import pytest

from streaming.features import RETENTION_MS, Payment, read_velocity, write_payments

T = 1_800_000_000_000
MINUTE = 60_000


@pytest.fixture
def client():
    return fakeredis.FakeRedis()


def pay(n: int, at: int, card="card_a", device="dev_a", amount=100) -> Payment:
    return Payment(f"txn-{n}", at, card, device, amount)


def test_windows_count_and_sum_by_event_time(client):
    write_payments(client, [pay(1, T), pay(2, T - 5 * MINUTE), pay(3, T - 30 * MINUTE)])
    f = read_velocity(client, "card", "card_a", T)
    assert (f["count_1m"], f["count_10m"], f["count_60m"]) == (1, 2, 3)
    assert f["amount_minor_60m"] == 300


def test_window_excludes_its_left_edge_and_includes_as_of(client):
    write_payments(client, [pay(1, T - MINUTE), pay(2, T)])
    assert read_velocity(client, "card", "card_a", T)["count_1m"] == 1


def test_duplicates_and_replays_change_nothing(client):
    batch = [pay(1, T), pay(2, T - MINUTE), pay(1, T)]
    write_payments(client, batch)
    before = read_velocity(client, "card", "card_a", T)
    write_payments(client, batch)
    assert read_velocity(client, "card", "card_a", T) == before
    assert before["count_10m"] == 2


def test_late_payment_lands_at_its_event_time(client):
    write_payments(client, [pay(1, T)])
    write_payments(client, [pay(2, T - 9 * MINUTE)])
    f = read_velocity(client, "card", "card_a", T)
    assert (f["count_1m"], f["count_10m"]) == (1, 2)


def test_future_payments_do_not_leak_into_an_earlier_as_of(client):
    write_payments(client, [pay(1, T), pay(2, T + MINUTE)])
    assert read_velocity(client, "card", "card_a", T)["count_60m"] == 1


def test_device_sees_distinct_cards(client):
    write_payments(client, [pay(i, T, card=f"card_{i % 3}") for i in range(6)])
    f = read_velocity(client, "device", "dev_a", T)
    assert (f["count_1m"], f["distinct_cards_1m"]) == (6, 3)


def test_card_present_payment_has_no_device_history(client):
    write_payments(client, [pay(1, T, device=None)])
    assert read_velocity(client, "card", "card_a", T)["distinct_devices_1m"] == 0
    assert client.keys("feat:device:*") == []


def test_history_beyond_retention_is_trimmed(client):
    write_payments(client, [pay(1, T - RETENTION_MS - 1)])
    write_payments(client, [pay(2, T)])
    assert client.zcard("feat:card:card_a") == 1


def test_unknown_entity_reads_as_zeros(client):
    assert set(read_velocity(client, "card", "nobody", T).values()) == {0}
