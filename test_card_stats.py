import unittest
from bs4 import BeautifulSoup
from card_stats import card_stats, parse_count


class CounterTests(unittest.TestCase):
    def test_counts(self):
        for label, expected in [('999', 999), ('1,234', 1234), ('1.234', 1234),
                                ('1.26K', 1260), ('1,2k', 1200), ('3.33M', 3330000)]:
            self.assertEqual(parse_count(label), expected)

    def test_abbreviated_likes_and_missing_shares(self):
        card = BeautifulSoup('<span class="dp-post-likes"><i class="count">2.75K</i></span>', 'html.parser')
        self.assertEqual(card_stats(card), {'likes': 2750})
