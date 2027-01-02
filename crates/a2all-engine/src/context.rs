//! Token estimation and context-budget trimming for turn history.

use a2all_core::Message;

/// Env var overriding the default context budget (in estimated tokens).
pub const BUDGET_ENV: &str = "A2ALL_CONTEXT_BUDGET_TOKENS";
/// Env var capping tool calls per turn (the per-turn step guard).
pub const MAX_STEPS_ENV: &str = "A2ALL_MAX_TOOL_CALLS";
/// Env var capping reported total tokens per turn.
pub const MAX_TURN_TOKENS_ENV: &str = "A2ALL_MAX_TURN_TOKENS";

/// Rough token estimate (~4 chars/token, rounded up).
pub fn estimate_tokens(text: &str) -> usize {
    text.chars().count().div_ceil(4)
}

/// Estimated tokens for one message including role/framing overhead.
pub fn estimate_message_tokens(m: &Message) -> usize {
    estimate_tokens(&m.content) + 4
}

/// Parse a positive `usize` from a string value.
pub fn parse_positive_usize(raw: &str) -> Option<usize> {
    raw.trim().parse::<usize>().ok().filter(|n| *n > 0)
}

/// Parse a positive `usize` from an environment variable.
pub fn env_usize(name: &str) -> Option<usize> {
    std::env::var(name)
        .ok()
        .as_deref()
        .and_then(parse_positive_usize)
}

/// Outcome of applying the context budget.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrimReport {
    pub dropped_messages: usize,
    pub tokens_before: usize,
    pub tokens_after: usize,
    pub budget: usize,
}

/// Trim `history` so `system_prompt_tokens + history + prompt_tokens` fits `budget`.
///
/// Preserves all leading `system` messages (or the first message when there is
/// no leading `system` message) and always keeps the most recent message;
/// drops the oldest remaining messages first. Returns `None` when nothing had
/// to be trimmed.
pub fn apply_budget(
    history: &mut Vec<Message>,
    system_prompt_tokens: usize,
    prompt_tokens: usize,
    budget: usize,
) -> Option<TrimReport> {
    let total = |h: &[Message]| -> usize {
        system_prompt_tokens + prompt_tokens + h.iter().map(estimate_message_tokens).sum::<usize>()
    };
    let before = total(history);
    if before <= budget || history.is_empty() {
        return None;
    }

    let leading_system = history.iter().take_while(|m| m.role == "system").count();
    let keep_head = if leading_system > 0 {
        leading_system
    } else {
        // Keep the first message as initial task context when no system message leads.
        1
    };

    let mut dropped = 0;
    while history.len() > keep_head + 1 && total(history) > budget {
        history.remove(keep_head);
        dropped += 1;
    }
    (dropped > 0).then(|| TrimReport {
        dropped_messages: dropped,
        tokens_before: before,
        tokens_after: total(history),
        budget,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn m(role: &str, n: usize) -> Message {
        Message {
            role: role.into(),
            content: "x".repeat(n),
        }
    }

    #[test]
    fn estimates() {
        assert_eq!(estimate_tokens(""), 0);
        assert_eq!(estimate_tokens("abcd"), 1);
        assert_eq!(estimate_tokens("abcde"), 2);
        assert_eq!(estimate_tokens("ééééé"), 2);
        assert_eq!(estimate_message_tokens(&m("user", 8)), 6);
    }

    #[test]
    fn parse_positive_usize_filters_invalid_and_zero() {
        assert_eq!(parse_positive_usize("0"), None);
        assert_eq!(parse_positive_usize("-5"), None);
        assert_eq!(parse_positive_usize("abc"), None);
        assert_eq!(parse_positive_usize(" 4096 "), Some(4096));
    }

    #[test]
    fn empty_history_and_under_budget_untouched() {
        let mut empty = Vec::new();
        assert!(apply_budget(&mut empty, 50, 50, 10).is_none());

        let mut h = vec![m("user", 40), m("assistant", 40)];
        assert!(apply_budget(&mut h, 0, 10, 1000).is_none());
        assert_eq!(h.len(), 2);
    }

    #[test]
    fn trims_oldest_keeps_system_and_recent() {
        let mut h = vec![
            m("system", 40),
            m("user", 400),
            m("assistant", 400),
            m("user", 40),
            m("assistant", 40),
        ];
        let r = apply_budget(&mut h, 0, 10, 100).unwrap();
        assert_eq!(h.len(), 3);
        assert_eq!(h[0].role, "system");
        assert_eq!(h[1].role, "user");
        assert_eq!(h[1].content.len(), 40);
        assert_eq!(h[2].role, "assistant");
        assert_eq!(h[2].content.len(), 40);
        assert_eq!(r.dropped_messages, 2);
        assert!(r.tokens_after <= 100 && r.tokens_before > 100);
    }

    #[test]
    fn trims_oldest_keeps_multiple_leading_system_messages() {
        let mut h = vec![
            m("system", 20),
            m("system", 20),
            m("user", 400),
            m("assistant", 40),
        ];
        let r = apply_budget(&mut h, 0, 10, 60).unwrap();
        assert_eq!(h.len(), 3);
        assert_eq!(h[0].role, "system");
        assert_eq!(h[1].role, "system");
        assert_eq!(h[2].role, "assistant");
        assert_eq!(r.dropped_messages, 1);
    }

    #[test]
    fn trims_oldest_keeps_first_message_when_no_system() {
        let mut h = vec![
            Message {
                role: "user".into(),
                content: "first task".into(),
            },
            m("assistant", 400),
            m("user", 400),
            Message {
                role: "assistant".into(),
                content: "latest".into(),
            },
        ];
        let r = apply_budget(&mut h, 0, 10, 60).unwrap();
        assert_eq!(h.len(), 2);
        assert_eq!(h[0].content, "first task");
        assert_eq!(h[1].content, "latest");
        assert_eq!(r.dropped_messages, 2);
    }

    #[test]
    fn always_keeps_head_and_latest_message() {
        let mut h = vec![m("system", 400), m("user", 4000), m("assistant", 4000)];
        let r = apply_budget(&mut h, 0, 0, 10).unwrap();
        assert_eq!(h.len(), 2);
        assert_eq!(h[0].role, "system");
        assert_eq!(h[1].role, "assistant");
        assert_eq!(r.dropped_messages, 1);

        let mut two = vec![m("user", 4000), m("assistant", 4000)];
        assert!(apply_budget(&mut two, 0, 0, 10).is_none());
        assert_eq!(two.len(), 2);
    }

    #[test]
    fn counts_system_prompt_and_prompt_tokens() {
        let mut h = vec![m("system", 40), m("user", 80), m("assistant", 40)];
        // system msg = 14, user = 24, assistant = 14 (total history = 52)
        // With system_prompt=30 + prompt=30 => total 112 > budget 90; dropping user gives 88 <= 90.
        let r = apply_budget(&mut h, 30, 30, 90).unwrap();
        assert_eq!(r.dropped_messages, 1);
        assert_eq!(r.tokens_before, 112);
        assert_eq!(r.tokens_after, 88);
    }
}
