//! Keeping what others send within bounds.
//!
//! Anyone in a room can send as much as they like of what a call holds on
//! to, and each of it costs something every time the call looks at it.

use std::collections::HashMap;

/// Which of `items` to forget after one of `user` was added to them, if they
/// are too many now: the oldest of `user` if those are more than `of_user`,
/// or else, if all are more than `total`, the oldest of whoever has the
/// most. So nobody can push out what is of others. An item is what to call
/// it by, whose it is and when it is from.
pub fn surplus<'a, K>(
    items: &(impl Iterator<Item = (K, &'a str, u64)> + Clone),
    user: &str,
    of_user: usize,
    total: usize,
) -> Option<K> {
    let of = |user: &str| items.clone().filter(|(_, whose, _)| *whose == user).count();
    let oldest = |out: &dyn Fn(&str) -> bool| {
        let theirs = items.clone().filter(|(_, whose, _)| out(whose));
        theirs.min_by_key(|(_, _, at)| *at).map(|(key, _, _)| key)
    };
    if of(user) > of_user {
        return oldest(&|whose| whose == user);
    }
    if items.clone().count() <= total {
        return None;
    }
    let mut counts: HashMap<&str, usize> = HashMap::new();
    for (_, whose, _) in items.clone() {
        *counts.entry(whose).or_default() += 1;
    }
    let most = counts.values().max();
    oldest(&|whose| counts.get(whose) == most)
}

#[cfg(test)]
mod tests {
    use super::*;

    const OF_USER: usize = 16;
    const TOTAL: usize = 256;

    /// The numbers of what is kept of items of these users, added in this
    /// order.
    fn kept<'a>(users: impl IntoIterator<Item = &'a str>) -> Vec<u64> {
        let mut items: Vec<(u64, &str)> = Vec::new();
        for (n, user) in (0..).zip(users) {
            items.push((n, user));
            let all = items.iter().map(|&(n, user)| (n, user, n));
            if let Some(gone) = surplus(&all, user, OF_USER, TOTAL) {
                items.retain(|&(n, _)| n != gone);
            }
        }
        items.into_iter().map(|(n, _)| n).collect()
    }

    #[test]
    fn nobody_can_push_out_what_is_of_another() {
        let flood = std::iter::repeat_n("@eve:elsewhere", 1_000);
        let kept = kept(["@bob:x"].into_iter().chain(flood));
        // Of one user the last ones stay.
        assert_eq!(kept, [0].into_iter().chain(985..=1_000).collect::<Vec<_>>());
    }

    #[test]
    fn many_together_push_out_their_own_first() {
        let users: Vec<String> = (0..200).map(|n| format!("@eve{n}:elsewhere")).collect();
        let flood = users.iter().flat_map(|u| std::iter::repeat_n(&**u, 10));
        let kept = kept(["@bob:x"].into_iter().chain(flood));
        assert_eq!(kept.len(), TOTAL);
        assert_eq!(kept[0], 0);
    }

    #[test]
    fn of_as_many_users_as_there_is_room_for_the_last_stay() {
        let users: Vec<String> = (0..300).map(|n| format!("@user{n}:x")).collect();
        let kept = kept(users.iter().map(|user| &**user));
        assert_eq!(kept, (44..300).collect::<Vec<_>>());
    }
}
