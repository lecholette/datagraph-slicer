from pathlib import Path

import pytest

from datagraph_slicer.ingestor import StaleSnapshotError
from datagraph_slicer.store import DataGraphStore
from datagraph_slicer.slicer import slice_semantic_context
from datagraph_slicer.validator import validate_semantic_view_ddl


def test_native_verified_queries_are_indexed_and_bad_entries_reported(tmp_path: Path):
    (tmp_path / 'view.sql').write_text("""
create semantic view SV_BOOKING
 tables (b as bookings primary key (id))
 metrics (b.total as sum(b.amount))
 ai_verified_queries (
   q_one as (question 'What''s the total?' sql 'select sum(amount) from bookings where status = ''OK'''),
   q_two as (question 'Second question' sql $$select count(*) from bookings where x in (1,2)$$),
   bad_entry as (question 'Missing SQL')
 );
""")
    with DataGraphStore(tmp_path / 'g.sqlite') as store:
        summary = store.sync(tmp_path)
        rows = store.rows('SELECT question, sql_query FROM verified_queries ORDER BY question')
        assert summary['verified_queries_indexed'] == 2
        assert any(r['question'] == "What's the total?" and "status = 'OK'" in r['sql_query'] for r in rows)
        assert any(r['question'] == 'Second question' and 'in (1,2)' in r['sql_query'] for r in rows)
        assert any(d['code'] == 'SV_VERIFIED_QUERY_PARSE_INCOMPLETE' for d in store.list_diagnostics())


def test_scoped_freshness_and_scope_changes(tmp_path: Path):
    for project in ('a', 'b'):
        (tmp_path / project).mkdir()
        (tmp_path / project / 'model.sql').write_text('select 1 as id')
    with DataGraphStore(tmp_path / 'g.sqlite') as store:
        store.sync(tmp_path, scope=['a'])
        store.verify_freshness()
        (tmp_path / 'b' / 'model.sql').write_text('select 2 as id')
        store.verify_freshness()
        (tmp_path / 'a' / 'model.sql').write_text('select 3 as id')
        with pytest.raises(StaleSnapshotError):
            store.verify_freshness()
        store.sync(tmp_path, scope=['a'])
        store.sync(tmp_path, scope=['b'])
        store.verify_freshness()
        assert store.get_node('model:model') is not None


def test_ratio_lint_distinguishes_duration_and_real_ratios(tmp_path: Path):
    sql = '''create semantic view v tables (b as bookings primary key (id))
      metrics (b.mean_duration as avg(b.booking_duration),
               b.mean_flight_duration as avg(b.flight_segment_duration_minutes),
               b.mean_rate as avg(b.conversion_rate),
               b.mean_ratio as avg(b.revenue / nullif(b.orders, 0)),
               b.mean_div0 as avg(div0(b.revenue, b.orders)),
               b.scaled_duration as avg(b.seconds / 60));'''
    with DataGraphStore(tmp_path / 'g.sqlite') as store:
        result = validate_semantic_view_ddl(store, sql)
    messages = [d['message'] for d in result['diagnostics'] if d['code'] == 'SV_NON_ADDITIVE_RATIO_AVERAGING']
    assert not any('mean_duration' in m or 'mean_flight_duration' in m or 'scaled_duration' in m for m in messages)
    assert any('mean_rate' in m for m in messages)
    assert any('mean_ratio' in m for m in messages)
    assert any('mean_div0' in m for m in messages)


def test_native_verified_query_literals_are_redacted_in_slices(tmp_path: Path):
    (tmp_path / 'view.sql').write_text("""
create semantic view SV_BOOKING tables (b as bookings primary key (id))
metrics (b.total as sum(b.amount))
ai_verified_queries (q as (question 'Spend for user@example.com?'
    sql 'select sum(amount) as total from bookings where email = ''user@example.com'' and ssn = ''123-45-6789'''));
""")
    with DataGraphStore(tmp_path / 'g.sqlite') as store:
        store.sync(tmp_path)
        rendered = slice_semantic_context(store, ['SV_BOOKING.total'], max_tokens=5000)['rendered']
    assert 'user@example.com' not in rendered
    assert '123-45-6789' not in rendered
    assert 'REDACTED_PII' in rendered


def test_metric_slices_only_include_relevant_verified_examples(tmp_path: Path):
    (tmp_path / 'view.sql').write_text("""
create semantic view SV_BOOKING tables (b as bookings primary key (id))
metrics (b.gbv as sum(b.amount), b.booking_count as count(b.id))
ai_verified_queries (
 q_spend as (question 'Spend?' sql 'select sum(amount) from bookings'),
 q_count as (question 'Bookings?' sql 'select count(id) as booking_count from bookings'),
 q_unrelated as (question 'Text?' sql 'select ''gbv'' as label from bookings'),
 q_other as (question 'Other spend?' sql 'select sum(x.amount) from bookings b join other x on b.id = x.id'),
 q_same_name as (question 'Other gbv?' sql 'select gbv from other')
);
""")
    with DataGraphStore(tmp_path / 'g.sqlite') as store:
        store.sync(tmp_path)
        spend = slice_semantic_context(store, ['SV_BOOKING.gbv'], max_tokens=5000)
        counts = slice_semantic_context(store, ['SV_BOOKING.booking_count'], max_tokens=5000)
    assert [v['question'] for v in spend['verified_queries']] == ['Spend?']
    assert [v['question'] for v in counts['verified_queries']] == ['Bookings?']
    assert spend['verified_queries_not_selected_count'] == 4
