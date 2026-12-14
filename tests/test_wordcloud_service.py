from datetime import UTC, datetime
from zoneinfo import ZoneInfo

from libs.wordcloud_service import (
    build_during_since_timestamp,
    clear_all_message_tokens,
    get_schedule_during_days,
    learn_from_text,
    learn_from_texts,
    parse_during_days,
    parse_schedule_time,
    should_execute_schedule,
    update_compounds,
    update_last_executed,
)

JST = ZoneInfo("Asia/Tokyo")


def test_parse_schedule_time_accepts_hh_mm():
    assert parse_schedule_time("09:30") == (9, 30)
    assert parse_schedule_time("24:00") is None
    assert parse_schedule_time("bad") is None


def test_parse_during_days_validates_positive_integer():
    assert parse_during_days(None) is None
    assert parse_during_days("1") == 1

    try:
        parse_during_days("0")
        assert False
    except ValueError:
        assert True


def test_build_during_since_timestamp_uses_jst_day_boundary(monkeypatch):
    monkeypatch.setattr(
        "libs.wordcloud_service.discord_utcnow",
        lambda: datetime(2026, 3, 13, 10, 45, tzinfo=UTC),
    )

    assert build_during_since_timestamp(1) == "2026-03-12T15:00:00+00:00"
    assert build_during_since_timestamp(2) == "2026-03-11T15:00:00+00:00"


def test_get_schedule_during_days_matches_frequency():
    now = datetime(2026, 3, 31, 9, 0, tzinfo=JST)

    assert get_schedule_during_days("daily", now) == 1
    assert get_schedule_during_days("weekly", now) == 7
    assert get_schedule_during_days("monthly", now) == 31


def test_should_execute_schedule_for_weekly_only_once_per_week():
    now = datetime(2026, 3, 16, 9, 0, tzinfo=JST)

    assert should_execute_schedule("weekly", None, now, JST) is True
    assert (
        should_execute_schedule(
            "weekly",
            "2026-03-16T00:00:00+09:00",
            now,
            JST,
        )
        is False
    )


def test_should_execute_schedule_for_daily_compares_dates_only():
    now = datetime(2026, 3, 12, 9, 0, tzinfo=JST)

    assert should_execute_schedule("daily", None, now, JST) is True
    assert (
        should_execute_schedule("daily", "2026-03-11T23:50:00+09:00", now, JST) is True
    )
    assert (
        should_execute_schedule("daily", "2026-03-12T00:00:00+09:00", now, JST) is False
    )


def test_should_execute_schedule_for_monthly_on_actual_month_end():
    now_april_end = datetime(2026, 4, 30, 9, 0, tzinfo=JST)

    assert should_execute_schedule("monthly", None, now_april_end, JST) is True
    assert (
        should_execute_schedule(
            "monthly",
            "2026-04-01T00:00:00+09:00",
            now_april_end,
            JST,
        )
        is False
    )


def test_should_execute_schedule_for_monthly_not_on_non_month_end_day():
    now_not_end = datetime(2026, 4, 29, 9, 0, tzinfo=JST)

    assert should_execute_schedule("monthly", None, now_not_end, JST) is False


class _CollectionStub:
    def __init__(self):
        self.calls = []

    def update_one(self, query, update, upsert=False):
        self.calls.append((query, update, upsert))


class _DBStub:
    def __init__(self):
        self.unigrams = _CollectionStub()
        self.ngrams = _CollectionStub()


class _UnigramCollectionForUpdateStub:
    def __init__(self, docs):
        self._docs = docs
        self._docs_by_word = {doc["word"]: doc for doc in docs}
        self._total = sum(doc["count"] for doc in docs)

    def aggregate(self, _pipeline):
        return iter([{"_id": None, "total": self._total}])

    def find(self, *_args, **_kwargs):
        return self._docs

    def find_one(self, query):
        return self._docs_by_word.get(query["word"])


class _NgramCollectionForUpdateStub:
    def __init__(self, docs):
        self._docs = docs
        self._docs_by_ngram = {tuple(doc["ngram"]): doc for doc in docs}

    def find(self, *_args, **_kwargs):
        return self._docs

    def find_one(self, query):
        return self._docs_by_ngram.get(tuple(query["ngram"]))


class _CompoundsCollectionForUpdateStub:
    def __init__(self):
        self.calls = []

    def update_one(self, query, update, upsert=False):
        self.calls.append((query, update, upsert))


class _UpdateCompoundsDBStub:
    def __init__(self, unigram_docs, ngram_docs):
        self.unigrams = _UnigramCollectionForUpdateStub(unigram_docs)
        self.ngrams = _NgramCollectionForUpdateStub(ngram_docs)
        self.compounds = _CompoundsCollectionForUpdateStub()


class _BulkCollectionStub:
    def __init__(self):
        self.bulk_calls = []

    def bulk_write(self, operations, ordered=False):
        self.bulk_calls.append((operations, ordered))


class _BatchLearnDBStub:
    def __init__(self):
        self.unigrams = _BulkCollectionStub()
        self.ngrams = _BulkCollectionStub()


class _UpdateManyResultStub:
    def __init__(self, modified_count: int):
        self.modified_count = modified_count


class _MessagesCollectionForTokenResetStub:
    def __init__(self, modified_count: int):
        self.modified_count = modified_count
        self.calls = []

    def update_many(self, query, update):
        self.calls.append((query, update))
        return _UpdateManyResultStub(self.modified_count)


class _TokenResetDBStub:
    def __init__(self, modified_count: int):
        self.messages = _MessagesCollectionForTokenResetStub(modified_count)


def test_learn_from_text_does_not_create_ngram_across_particle():
    db = _DBStub()

    learn_from_text(db, "記憶の人間")

    # Unigrams are still learned.
    assert len(db.unigrams.calls) == 2
    # No ngram should be created across "の".
    assert db.ngrams.calls == []


def test_learn_from_text_creates_trigram_for_adjacent_tokens():
    db = _DBStub()

    learn_from_text(db, "経済社会問題")

    learned_ngrams = [call[0]["ngram"] for call in db.ngrams.calls]

    assert ["経済", "社会"] in learned_ngrams
    assert ["社会", "問題"] in learned_ngrams
    assert ["経済", "社会", "問題"] in learned_ngrams


def test_learn_from_text_does_not_create_trigram_across_particle():
    db = _DBStub()

    learn_from_text(db, "経済の社会問題")

    learned_ngrams = [call[0]["ngram"] for call in db.ngrams.calls]

    assert ["社会", "問題"] in learned_ngrams
    assert ["経済", "社会", "問題"] not in learned_ngrams


def test_update_compounds_promotes_overlapping_bigrams_to_trigram():
    db = _UpdateCompoundsDBStub(
        unigram_docs=[
            {"word": "ミラノ", "count": 20},
            {"word": "風", "count": 20},
            {"word": "ドリア", "count": 20},
            {"word": "その他", "count": 340},
        ],
        ngram_docs=[
            {"ngram": ["ミラノ", "風"], "count": 10},
            {"ngram": ["風", "ドリア"], "count": 10},
        ],
    )

    update_compounds(db)

    saved_words = [call[0]["word"] for call in db.compounds.calls]

    assert "ミラノ風" in saved_words
    assert "風ドリア" in saved_words
    assert "ミラノ風ドリア" in saved_words


def test_learn_from_texts_uses_bulk_write_and_aggregates_counts():
    db = _BatchLearnDBStub()

    learn_from_texts(db, ["経済社会問題", "経済社会問題"], workers=1)

    assert len(db.unigrams.bulk_calls) == 1
    assert len(db.ngrams.bulk_calls) == 1

    unigram_ops = db.unigrams.bulk_calls[0][0]
    unigram_counts = {
        op._filter["word"]: op._doc["$inc"]["count"] for op in unigram_ops
    }
    assert unigram_counts["経済"] == 2
    assert unigram_counts["社会"] == 2
    assert unigram_counts["問題"] == 2


def test_clear_all_message_tokens_unsets_tokens_field_and_returns_count():
    db = _TokenResetDBStub(modified_count=123)

    modified_count = clear_all_message_tokens(db)

    assert modified_count == 123
    assert db.messages.calls == [({}, {"$unset": {"tokens": ""}})]


class _ScheduleDBStub:
    def __init__(self):
        self.guild_settings = _CollectionStub()


def test_update_last_executed_updates_schedules_array_element(monkeypatch):
    monkeypatch.setattr(
        "libs.wordcloud_service.discord_utcnow",
        lambda: datetime(2026, 3, 13, 10, 45, tzinfo=UTC),
    )

    db = _ScheduleDBStub()

    update_last_executed(db, "guild_1", "channel_2", "daily")

    assert len(db.guild_settings.calls) == 1
    query, update, upsert = db.guild_settings.calls[0]
    assert upsert is False
    # チャンネル・周波数はトップレベルではなく schedules 配列内の要素から特定する
    assert query == {
        "guild_id": "guild_1",
        "schedules": {
            "$elemMatch": {
                "channel_id": "channel_2",
                "frequency": "daily",
                "type": "wordcloud",
            }
        },
    }
    # 配列インデックス付きの更新であること
    assert update == {
        "$set": {"schedules.$.last_executed": "2026-03-13T10:45:00+00:00"}
    }
