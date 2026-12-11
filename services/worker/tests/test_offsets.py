from crawler_worker.offsets import OffsetTracker


def test_commit_waits_for_contiguous_prefix():
    t = OffsetTracker()
    for off in (10, 11, 12, 13):
        t.started("p0", off)
    t.finished("p0", 12)
    t.finished("p0", 11)
    assert t.take_ready() == {}  # 10 still running
    t.finished("p0", 10)
    assert t.take_ready() == {"p0": 13}  # 10, 11, 12 done -> next to read is 13
    assert t.take_ready() == {}
    t.finished("p0", 13)
    assert t.take_ready() == {"p0": 14}


def test_partitions_are_independent_and_droppable():
    t = OffsetTracker()
    t.started("p0", 1)
    t.started("p1", 5)
    t.finished("p1", 5)
    assert t.take_ready(only={"p0"}) == {}
    assert t.take_ready(only={"p1"}) == {"p1": 6}
    t.drop(["p0"])
    t.finished("p0", 1)  # finished after revocation: ignored
    assert t.take_ready() == {}
