import ast
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
BOT_PATH = ROOT / "bot.py"


class PrizeDeliverySourceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.source = BOT_PATH.read_text(encoding="utf-8")
        cls.tree = ast.parse(cls.source)
        cls.functions = {
            node.name: node
            for node in cls.tree.body
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        }

    def function_source(self, name):
        return ast.get_source_segment(self.source, self.functions[name])

    def test_both_prize_artworks_are_tracked(self):
        self.assertTrue((ROOT / "bear.png").is_file())
        self.assertTrue((ROOT / "heart.jpg").is_file())
        self.assertGreater((ROOT / "bear.png").stat().st_size, 10_000)
        self.assertGreater((ROOT / "heart.jpg").stat().st_size, 1_000)

    def test_prize_sender_routes_to_matching_artwork(self):
        source = self.function_source("send_prize_message")
        self.assertIn('send_heart_photo if prize_type == "heart" else send_bear_photo', source)
        self.assertIn("return await sender(", source)

    def test_photo_fallback_preserves_entities_buttons_and_reply(self):
        source = self.function_source("send_prize_photo")
        self.assertGreaterEqual(source.count('fallback["entities"] = caption_entities'), 2)
        self.assertGreaterEqual(source.count('fallback["reply_markup"] = keyboard'), 2)
        self.assertGreaterEqual(source.count('fallback["reply_parameters"]'), 2)

    def test_long_caption_continues_as_reply_without_duplicate_keyboard(self):
        source = self.function_source("send_prize_photo")
        self.assertIn('if caption and len(caption) > 1024:', source)
        self.assertIn('payload["reply_parameters"] = {"message_id": photo_message["message_id"]}', source)
        self.assertIn("The inline keyboard is already attached to the photo above.", source)
        long_caption = source.split('if caption and len(caption) > 1024:', 1)[1].split(
            "# Return the photo message", 1
        )[0]
        self.assertNotIn('payload["reply_markup"] = keyboard', long_caption)

    def test_saved_win_template_removes_legacy_text_promo(self):
        source = self.function_source("prepare_custom_win_message")
        self.assertIn('"дешёвые звёзды" in line.casefold()', source)
        self.assertIn('replace_text_preserving_entities(', source)
        self.assertIn('entities = [item for item in entities if int(item.get("length", 0)) > 0]', source)

    def test_winner_announcement_has_stflow_button_and_pins_photo(self):
        source = self.function_source("process_message")
        self.assertIn('"url": AD_BUTTON_URL', source)
        self.assertIn("winner_message = await send_prize_message(", source)
        self.assertIn('await pin_chat_message(int(chat["id"]), int(winner_message["message_id"]))', source)

    def test_admin_request_has_decision_buttons_and_prize_image(self):
        source = self.function_source("process_message")
        self.assertIn('f"win:approve:{win_id}"', source)
        self.assertIn('f"win:reject:{win_id}"', source)
        self.assertIn("admin_caption_entities", source)
        self.assertIn("await send_prize_message(", source)

    def test_admin_testwin_is_private_command_and_uses_test_flag(self):
        helper = self.function_source("run_admin_test_win")
        private = self.function_source("process_private_command")
        self.assertIn('if not is_admin(admin_id):', helper)
        self.assertIn('if command == "/testwin":', private)
        self.assertIn('TRUE, %s)', helper)
        self.assertIn('is_test', helper)
        self.assertIn('🧪 ТЕСТОВАЯ ЗАЯВКА', helper)
        self.assertIn('🧪 ТЕСТОВАЯ ПОБЕДА', helper)

    def test_testwin_uses_same_prize_sender_and_does_not_issue_real_gift(self):
        helper = self.function_source("run_admin_test_win")
        callback = self.function_source("process_callback")
        self.assertIn('await send_prize_message(', helper)
        self.assertIn('await pin_chat_message(', helper)
        self.assertIn('win:approve:', helper)
        self.assertIn('win:reject:', helper)
        self.assertIn('if row["is_test"]:', callback)
        self.assertIn('Реальный подарок не выдаётся.', callback)
        self.assertIn("AND is_test=FALSE", callback)

    def test_pin_failure_notifies_admins(self):
        source = self.function_source("pin_chat_message")
        self.assertIn('safe_tg("pinChatMessage"', source)
        self.assertIn("await send_admins(", source)
        self.assertIn("Закреплять сообщения", source)

    def test_callback_rejects_invalid_win_ids(self):
        source = self.function_source("process_callback")
        self.assertIn("win_id = int(parts[2])", source)
        self.assertIn("if win_id <= 0:", source)
        self.assertIn("Некорректный номер заявки.", source)


if __name__ == "__main__":
    unittest.main()
