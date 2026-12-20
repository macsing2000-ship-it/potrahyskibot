"""Pure ranking rules for STAR BATTLE winners."""


def rank_unique_entries(entries, winners_count):
    """Return newest-first entries, with at most one prize per Telegram user.

    The newest paid message from a participant determines that participant's
    position. The input may arrive in any order.
    """
    limit = max(0, int(winners_count))
    if limit == 0:
        return []
    ordered = sorted(
        entries,
        key=lambda item: (item["created_at"], int(item["id"])),
        reverse=True,
    )
    winners = []
    seen_users = set()
    for entry in ordered:
        user_id = int(entry["telegram_user_id"])
        if user_id in seen_users:
            continue
        seen_users.add(user_id)
        winners.append(entry)
        if len(winners) >= limit:
            break
    return winners
