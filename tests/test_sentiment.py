import unittest

from services.socialtrend.sentiment import (
    analyze_sentiment,
    normalize_label,
    prepare_text,
)


class SentimentTests(unittest.TestCase):

    def test_positive(self):
        def classifier(text, **kwargs):
            return [{"label": "positive", "score": 0.95}]

        result = analyze_sentiment(
            "Synthetic positive test",
            classifier,
            "test-only"
        )

        self.assertEqual(result["sentiment"], "positive")
        self.assertEqual(result["nlp_status"], "processed")

    def test_negative(self):
        self.assertEqual(normalize_label("LABEL_0"), "negative")

    def test_neutral(self):
        self.assertEqual(normalize_label("LABEL_1"), "neutral")

    def test_empty_text(self):
        result = analyze_sentiment(" ", None, "test-only")

        self.assertEqual(result["nlp_status"], "skipped_empty")
        self.assertIsNone(result["sentiment"])

    def test_normalization(self):
        self.assertEqual(prepare_text(" hello   world "), "hello world")

    def test_invalid_label(self):
        with self.assertRaises(ValueError):
            normalize_label("unknown")

    def test_invalid_score(self):
        def classifier(text, **kwargs):
            return [{"label": "positive", "score": 1.5}]

        with self.assertRaises(ValueError):
            analyze_sentiment("test", classifier, "test-only")


if __name__ == "__main__":
    unittest.main()