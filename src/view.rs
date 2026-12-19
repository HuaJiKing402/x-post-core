//! 展示层的业务判定——两个前端共用同一份规则。
//!
//! 这里回答的是「这条帖子算什么状态」「这个状态该显示什么文案/颜色」这类问题。
//! 以前 native 写在 `state.rs::Row`、web 写在 `app.js::statusOf`，规则各一份，
//! 改一处忘一处就会跑偏（例如「已存档」要不要检查 md 文件，两端曾不一致）。
//!
//! 本模块只依赖 `Post` 和几个计数，不认识 HTTP 也不认识 egui：
//! - web 把 `PostState` 序列化进 `/api/state` 的每条帖子；
//! - native 的 `Row` 直接持有它。
//! 文案与颜色类别也在这里定，前端只负责把 `BadgeKind` 映射到自己的调色板。

use crate::model::Post;
use serde::{Deserialize, Serialize};

/// 一条帖子的存档状态。判定的唯一入口是 [`PostState::of`]。
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum PostState {
    /// 媒体已从 X 下架（下载时 404/410）。优先级最高。
    Gone,
    /// 纯文字帖，没有媒体要下。
    TextOnly,
    /// 媒体全部落盘且有正文 md。
    Archived,
    /// 下了一部分媒体。
    Partial,
    /// 有媒体但一条都没下。
    Pending,
}

impl PostState {
    /// 统一判定。参数：
    /// - `media`：媒体的总项数；
    /// - `dl`：已落盘的媒体项数；
    /// - `md`：正文 md 是否存在；
    /// - `gone`：媒体是否已失效。
    ///
    /// 注意 `md` 参与「已存档」判定：只有图片没有正文不算完整存档。
    pub fn of(media: usize, dl: usize, md: bool, gone: bool) -> Self {
        if gone {
            return Self::Gone;
        }
        if media == 0 {
            return Self::TextOnly;
        }
        if dl >= media && md {
            return Self::Archived;
        }
        if dl > 0 {
            return Self::Partial;
        }
        Self::Pending
    }

    /// 从 `Post` 与其索引计数判定，方便两端直接用库对象。
    pub fn for_post(p: &Post, dl: usize, md: bool) -> Self {
        Self::of(p.media.len(), dl, md, p.gone)
    }

    pub fn is_archived(self) -> bool {
        self == Self::Archived
    }

    /// 还值得下吗：失效的、纯文字的、已存档的都不进队列。
    pub fn is_downloadable(self) -> bool {
        matches!(self, Self::Pending | Self::Partial)
    }

    /// 卡片徽章的文字与语义类别。前端按 `BadgeKind` 上色，不自己判文字。
    pub fn badge(self) -> (&'static str, BadgeKind) {
        match self {
            Self::Gone => ("已失效", BadgeKind::Err),
            Self::TextOnly => ("纯文字", BadgeKind::Neutral),
            Self::Archived => ("已存档", BadgeKind::Ok),
            Self::Partial => ("部分", BadgeKind::Warn),
            Self::Pending => ("未下载", BadgeKind::Neutral),
        }
    }

    /// 详情弹窗里的状态文案（比徽章详细一点）。
    pub fn label(self) -> &'static str {
        match self {
            Self::Gone => "媒体已失效",
            Self::TextOnly => "无媒体",
            Self::Archived => "已存档",
            Self::Partial => "部分下载",
            Self::Pending => "未下载",
        }
    }
}

/// 徽章的语义颜色类别。前端各自映射到自己的色板（egui 的 Color32 / CSS class）。
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum BadgeKind {
    Ok,
    Warn,
    Err,
    Neutral,
}

/// 下载任务状态。核心库队列用 `&'static str`，这里收成 enum，
/// 让两端的 match 有穷尽检查，也不再散落字符串字面量。
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum JobState {
    Running,
    Queued,
    Partial,
    Error,
    Cancelled,
    /// 核心库以后新增的状态：不认识就按「其它」处理，别让界面崩。
    Unknown,
}

impl JobState {
    pub fn of(status: &str) -> Self {
        match status {
            crate::queue::RUNNING => Self::Running,
            crate::queue::QUEUED => Self::Queued,
            crate::queue::PARTIAL => Self::Partial,
            crate::queue::ERROR => Self::Error,
            crate::queue::CANCELLED => Self::Cancelled,
            _ => Self::Unknown,
        }
    }

    /// 是否还在占着队列位置（下载中 / 排队）。
    pub fn is_busy(self) -> bool {
        matches!(self, Self::Running | Self::Queued)
    }

    /// 是否算失败（含部分成功，界面要显出来）。
    pub fn is_failed(self) -> bool {
        matches!(self, Self::Error | Self::Partial)
    }

    /// 排序权重：正在下载的排前面，失败的排后面。
    pub fn rank(self) -> u8 {
        match self {
            Self::Running => 0,
            Self::Queued => 1,
            Self::Partial => 2,
            Self::Error => 3,
            _ => 4,
        }
    }

    /// 状态文案。web 的「下载中 n/total」这类动态部分由前端自己补。
    pub fn label(self) -> &'static str {
        match self {
            Self::Running => "下载中",
            Self::Queued => "排队",
            Self::Partial => "部分",
            Self::Error => "失败",
            Self::Cancelled => "已取消",
            Self::Unknown => "—",
        }
    }
}

/// 列表筛选档位。两端共用同一套语义，判断交给 [`Filter::matches`]。
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Filter {
    All,
    Pending,
    Archived,
    Gone,
}

impl Filter {
    pub fn label(self) -> &'static str {
        match self {
            Self::All => "全部",
            Self::Pending => "未下载",
            Self::Archived => "已存档",
            Self::Gone => "已失效",
        }
    }

    pub fn matches(self, st: PostState) -> bool {
        match self {
            Self::All => true,
            Self::Pending => st.is_downloadable(),
            Self::Archived => st.is_archived(),
            Self::Gone => st == PostState::Gone,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gone_wins_over_everything() {
        assert_eq!(PostState::of(10, 10, true, true), PostState::Gone);
        assert!(!PostState::of(10, 10, true, true).is_downloadable());
    }

    #[test]
    fn text_only_has_no_media_to_download() {
        let st = PostState::of(0, 0, true, false);
        assert_eq!(st, PostState::TextOnly);
        assert!(!st.is_downloadable());
        assert!(!st.is_archived());
    }

    #[test]
    fn archived_requires_md() {
        // 图片全下了但没正文 md —— 不算存档
        assert_eq!(PostState::of(3, 3, false, false), PostState::Partial);
        assert_eq!(PostState::of(3, 3, true, false), PostState::Archived);
    }

    #[test]
    fn partial_and_pending_are_downloadable() {
        assert!(PostState::of(3, 1, false, false).is_downloadable());
        assert!(PostState::of(3, 0, false, false).is_downloadable());
    }

    #[test]
    fn job_state_roundtrip_and_helpers() {
        assert_eq!(JobState::of("running"), JobState::Running);
        assert_eq!(JobState::of("queued"), JobState::Queued);
        assert_eq!(JobState::of("whatever"), JobState::Unknown);
        assert!(JobState::Queued.is_busy());
        assert!(JobState::Partial.is_failed());
        assert!(JobState::Running.rank() < JobState::Error.rank());
    }

    #[test]
    fn filter_matches_states() {
        assert!(Filter::All.matches(PostState::Gone));
        assert!(Filter::Pending.matches(PostState::Partial));
        assert!(!Filter::Pending.matches(PostState::Gone));
        assert!(Filter::Archived.matches(PostState::Archived));
        assert!(Filter::Gone.matches(PostState::Gone));
    }
}
