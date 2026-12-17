//! 已落盘字节区间集合。所有区间为半开区间 `[start, end)`，按起点排序且互不重叠。

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct IntervalSet {
    ranges: Vec<(u64, u64)>,
}

impl IntervalSet {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// 从持久记录恢复。拒绝空区间、倒置区间和重叠区间。
    pub(crate) fn from_ranges(mut ranges: Vec<(u64, u64)>) -> Option<Self> {
        ranges.sort_unstable();
        let mut set = Self::new();
        let mut last_end = 0u64;
        for (index, (start, end)) in ranges.into_iter().enumerate() {
            if start >= end || (index > 0 && start < last_end) {
                return None;
            }
            last_end = end;
            set.insert(start, end);
        }
        Some(set)
    }

    pub(crate) fn ranges(&self) -> &[(u64, u64)] {
        &self.ranges
    }

    pub(crate) fn clear(&mut self) {
        self.ranges.clear();
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.ranges.is_empty()
    }

    /// 插入并合并相邻或重叠区间。
    pub(crate) fn insert(&mut self, start: u64, end: u64) {
        if start >= end {
            return;
        }
        let mut new_start = start;
        let mut new_end = end;
        let mut merged = Vec::with_capacity(self.ranges.len() + 1);
        let mut placed = false;
        for &(s, e) in &self.ranges {
            if e < new_start {
                merged.push((s, e));
            } else if s > new_end {
                if !placed {
                    merged.push((new_start, new_end));
                    placed = true;
                }
                merged.push((s, e));
            } else {
                new_start = new_start.min(s);
                new_end = new_end.max(e);
            }
        }
        if !placed {
            merged.push((new_start, new_end));
        }
        self.ranges = merged;
    }

    /// 已覆盖的字节总数。
    pub(crate) fn covered(&self) -> u64 {
        self.ranges
            .iter()
            .fold(0u64, |acc, (s, e)| acc.saturating_add(e - s))
    }

    /// 从 0 开始的连续前缀长度。
    pub(crate) fn prefix_end(&self) -> u64 {
        match self.ranges.first() {
            Some(&(0, end)) => end,
            _ => 0,
        }
    }

    /// 截断到 `limit`，丢弃之后的区间。
    pub(crate) fn truncate(&mut self, limit: u64) {
        self.ranges.retain(|&(s, _)| s < limit);
        if let Some(last) = self.ranges.last_mut() {
            last.1 = last.1.min(limit);
        }
    }

    /// `[0, total)` 内尚未覆盖的空洞。
    pub(crate) fn gaps(&self, total: u64) -> Vec<(u64, u64)> {
        let mut gaps = Vec::new();
        let mut cursor = 0u64;
        for &(s, e) in &self.ranges {
            if s >= total {
                break;
            }
            if s > cursor {
                gaps.push((cursor, s));
            }
            cursor = cursor.max(e);
        }
        if cursor < total {
            gaps.push((cursor, total));
        }
        gaps
    }

    pub(crate) fn is_complete(&self, total: u64) -> bool {
        if total == 0 {
            return true;
        }
        self.ranges.len() == 1 && self.ranges[0].0 == 0 && self.ranges[0].1 >= total
    }
}

#[cfg(test)]
mod tests {
    use super::IntervalSet;

    #[test]
    fn merges_and_reports_gaps() {
        let mut set = IntervalSet::new();
        set.insert(10, 20);
        set.insert(0, 5);
        set.insert(5, 10);
        set.insert(30, 40);
        assert_eq!(set.ranges(), &[(0, 20), (30, 40)]);
        assert_eq!(set.covered(), 30);
        assert_eq!(set.gaps(50), vec![(20, 30), (40, 50)]);
        assert_eq!(set.prefix_end(), 20);
        set.insert(15, 35);
        assert_eq!(set.ranges(), &[(0, 40)]);
        assert!(set.is_complete(40));
        set.truncate(12);
        assert_eq!(set.ranges(), &[(0, 12)]);
    }

    #[test]
    fn rejects_overlapping_records() {
        assert!(IntervalSet::from_ranges(vec![(0, 10), (5, 12)]).is_none());
        assert!(IntervalSet::from_ranges(vec![(3, 3)]).is_none());
        assert!(IntervalSet::from_ranges(vec![(10, 20), (0, 10)]).is_some());
    }
}
