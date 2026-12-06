"""Local multilingual sentiment inference."""

from datetime import datetime, timezone

MODEL_ID = "cardiffnlp/twitter-xlm-roberta-base-sentiment"

LABELS = {
    "negative": "negative",
    "neutral": "neutral",
    "positive": "positive",
    "label_0": "negative",
    "label_1": "neutral",
    "label_2": "positive",
}


def normalize_label(label):
    normalized = str(label).strip().lower()

    if normalized not in LABELS:
        raise ValueError("Unsupported sentiment label")

    return LABELS[normalized]


def prepare_text(text):
    if not isinstance(text, str):
        return ""

    return " ".join(text.split())[:1000]


def analyze_sentiment(text, classifier, model_version):

    result = {
        "nlp_status": "not_processed",
        "sentiment": None,
        "sentiment_score": None,
        "model": MODEL_ID,
        "model_version": model_version,
        "inferred_at": datetime.now(timezone.utc).isoformat(),
    }

    text = prepare_text(text)

    if not text:
        result["nlp_status"] = "skipped_empty"
        return result

    prediction = classifier(
        text,
        truncation=True,
        max_length=128
    )[0]

    score = float(prediction["score"])

    if not 0 <= score <= 1:
        raise ValueError("Invalid model score")

    result["nlp_status"] = "processed"
    result["sentiment"] = normalize_label(
        prediction["label"]
    )
    result["sentiment_score"] = round(score, 6)

    return result