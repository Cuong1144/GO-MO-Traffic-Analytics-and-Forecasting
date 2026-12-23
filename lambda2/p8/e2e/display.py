"""Build the clone's M11 page without changing the V1 file or shared port."""
from ..limits import require


def build(template):
    page = template.decode("utf-8")
    changes = {
        '<p id="monitor-time"':'<p id="v2-progress" role="status"></p>\n    <p id="monitor-time"',
        '"Nguồn phút · chờ làm sạch"':'''(result.observed?.stream === e.stream_id &&
        result.observed?.latest?.event === e.event_time ? "Đã xử lý đến phút của mẫu này" : "Nguồn phút · chờ làm sạch")''',
        'monitor(result.monitor);':'''monitor(result.monitor);
    const snapshot = result.monitor;
    const progress = byId("v2-progress");
    if (snapshot) {
      const scheduler = snapshot.m07?.state;
      const states = {verified:"đã xác minh", retry:"đang chờ thử lại", waiting:"đợi dữ liệu",
        running:"đang chạy", published:"đã công bố"};
      const lag = snapshot.partitions.reduce((s,p) => s + p.lag, 0);
      progress.dataset.seq = snapshot.seq;
      progress.textContent = "M17 · Mẫu " + snapshot.seq + " · " + snapshot.partitions.length +
        " vị trí · Tồn đọng " + number(lag) + " · M07 " + (states[scheduler] || "chưa xác nhận");
    }'''
    }
    for old,new in changes.items():
        require(page.count(old)==1,"Incompatible Dashboard")
        page = page.replace(old,new)
    return page.encode("utf-8")
