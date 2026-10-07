"""실험 2 로그에서 grace별 숫자를 뽑는다. 사용: python3 summarize_exp2.py <실행 디렉터리>"""
import json
import re
import statistics
import sys
from datetime import datetime
from pathlib import Path

out = Path(sys.argv[1])


def wall(line):
    return datetime.fromisoformat(line.split()[0])


late_10_1 = [l for l in (out / "late.log").read_text().splitlines() if "occurredAt=2026-10-01" in l]
late_all = (out / "late.log").read_text().splitlines()

# 10/1 윈도우 끝(10/1 15:00Z)을 stream time이 처음 지난 벽시계 시각과, 10/1 마감 발행 벽시계 시각
crossed = [wall(l) for l in (out / "close-timeline.log").read_text().splitlines()
           if "윈도우 끝을 지남" in l and "windowEnd=2026-10-01T15:00:00Z" in l]
closed = [wall(l) for l in (out / "close-timeline.log").read_text().splitlines()
          if "정산 마감 발행" in l and "windowEnd=2026-10-01T15:00:00Z" in l]
delays = [(c - min(crossed)).total_seconds() for c in closed] if crossed and closed else []

buffer_max = 0
dropped = 0
for l in (out / "metrics.log").read_text().splitlines():
    for m in re.finditer(r"suppression-buffer-size-max\[[^\]]+\]=(\d+)", l):
        buffer_max = max(buffer_max, int(m.group(1)))
    m = re.search(r"dropped-records-total=(\d+)", l)
    if m:
        dropped = max(dropped, int(m.group(1)))

rec = json.loads((out / "reconcile-2026-10-01.json").read_text())

print(f"late-events(10/1 윈도우) {len(late_10_1)}건, 전체 {len(late_all)}건")
print(f"10/1 마감 발행 {len(closed)}건")
if delays:
    print(f"확정 지연(stream time이 자정을 지난 뒤 마감 발행까지, 벽시계) "
          f"최소 {min(delays):.0f}s / 중앙 {statistics.median(delays):.0f}s / 최대 {max(delays):.0f}s")
print(f"suppression-buffer-size-max 최댓값 {buffer_max} bytes")
print(f"dropped-records-total {dropped}")
print(f"reconcile 10/1 merchants={rec['merchants']} diffSum={rec['diffSum']} mismatches={len(rec['mismatches'])}")
