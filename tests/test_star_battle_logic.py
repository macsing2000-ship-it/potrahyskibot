import unittest

from star_battle_logic import rank_unique_entries


class StarBattleRankingTests(unittest.TestCase):
    def setUp(self):
        self.entries = [
            {"telegram_user_id": 10, "username": "alpha", "created_at": 10, "id": 1},
            {"telegram_user_id": 20, "username": "bravo", "created_at": 20, "id": 2},
            {"telegram_user_id": 10, "username": "alpha", "created_at": 30, "id": 3},
            {"telegram_user_id": 30, "username": "charlie", "created_at": 25, "id": 4},
        ]

    def test_latest_unique_participants_rank_first(self):
        winners = rank_unique_entries(self.entries, 10)
        self.assertEqual([w["telegram_user_id"] for w in winners], [10, 30, 20])
        self.assertEqual(winners[0]["id"], 3)

    def test_winner_limit_is_respected(self):
        winners = rank_unique_entries(self.entries, 2)
        self.assertEqual([w["telegram_user_id"] for w in winners], [10, 30])

    def test_one_participant_never_gets_two_prizes(self):
        winners = rank_unique_entries(self.entries, 10)
        ids = [w["telegram_user_id"] for w in winners]
        self.assertEqual(len(ids), len(set(ids)))

    def test_empty_and_zero_limit(self):
        self.assertEqual(rank_unique_entries([], 3), [])
        self.assertEqual(rank_unique_entries(self.entries, 0), [])

    def test_message_id_breaks_timestamp_ties(self):
        tied = [
            {"telegram_user_id": 1, "created_at": 100, "id": 2},
            {"telegram_user_id": 2, "created_at": 100, "id": 3},
        ]
        winners = rank_unique_entries(tied, 2)
        self.assertEqual([w["telegram_user_id"] for w in winners], [2, 1])


if __name__ == "__main__":
    unittest.main()
