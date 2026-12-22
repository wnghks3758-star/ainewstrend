"""학습과 동일한 6개 품질 피처(current)를 추출합니다."""

from concurrent.futures import ThreadPoolExecutor, as_completed
from difflib import SequenceMatcher
import re
from unicodedata import normalize

import numpy as np

EMBEDDING_MODEL = 'text-embedding-3-small'
EMBEDDING_DIMENSION = 768
MAX_SENTENCES = 49
MAX_TOKENS_PER_INPUT = 8190
BATCH_MAX_ITEMS = 256
BATCH_MAX_TOKENS = 35000

SPLIT_PATTERN = re.compile(r'(?<=[。！？])|(?:\r?\n[ \t]*){2,}')
EMAIL_PATTERN = re.compile(r'(?i)\b[\w.+-]+@[\w.-]+\.[A-Z]{2,}\b')
CREDENTIAL_PATTERN = re.compile(
    r'(?i)(?:sk-[A-Za-z0-9_-]{25,}|gh[pousr]_[A-Za-z0-9_]{20,}|(?:api[_-]?key|token)=[A-Za-z0-9_.%+-]{12,})'
)
ACCESS_CODE_PATTERN = re.compile(r'\b[A-Z0-9]{3,5}-[A-Z0-9]{3,5}-[A-Z0-9]{3,5}\b')

FEATURES = (
    'sim_max',
    'sim_top3',
    'centroid_cosine',
    'sentence_count',
    'title_non_echo_sentence_trigram_coverage',
    'body_characters',
)


def compact(text):
    return re.sub(r'\s+', ' ', text or '').strip()


def redact(text):
    text = EMAIL_PATTERN.sub('[email]', text or '')
    text = CREDENTIAL_PATTERN.sub('[credential]', text)
    if 'scan the qr code' in text.lower():
        text = ACCESS_CODE_PATTERN.sub('[short access code]', text)
    return text


def normalize_text(text):
    return re.sub(r'[\W_]+', '', normalize('NFKC', text or '').casefold())


def _trigrams(value):
    return {value[i:i + 3] for i in range(len(value) - 2)}


def _same_title(sentence, title):
    return sentence == title or (
        len(title) >= 8
        and 0.75 <= len(sentence) / len(title) <= 1.25
        and SequenceMatcher(None, sentence, title, autojunk=False).ratio() >= 0.90
    )


def _split_sentences(bodies, nlp):
    chunks = (
        (part, index)
        for index, body in enumerate(bodies)
        for part in SPLIT_PATTERN.split(redact(body))
        if part.strip()
    )
    grouped = [[] for _ in range(len(bodies))]
    for doc, index in nlp.pipe(chunks, as_tuples=True, batch_size=128):
        grouped[index].extend(text for sent in doc.sents if len(text := compact(sent.text)) > 5)
    for index, body in enumerate(bodies):
        if not grouped[index]:
            fallback = compact(redact(body))
            if fallback:
                grouped[index] = [fallback]
    return grouped


def _make_batches(token_inputs):
    batch = []
    token_count = 0
    for index, tokens in enumerate(token_inputs):
        if batch and (len(batch) == BATCH_MAX_ITEMS or token_count + len(tokens) > BATCH_MAX_TOKENS):
            yield batch
            batch = []
            token_count = 0
        batch.append(index)
        token_count += len(tokens)
    if batch:
        yield batch


def _embed_tokens(token_inputs, api_key, *, max_workers=4):
    from openai import OpenAI

    vectors = np.empty((len(token_inputs), EMBEDDING_DIMENSION), dtype=np.float32)
    total_tokens = 0
    if not token_inputs:
        return vectors, total_tokens

    def _run_batch(client, indices):
        response = client.embeddings.create(
            model=EMBEDDING_MODEL,
            input=[token_inputs[i] for i in indices],
            dimensions=EMBEDDING_DIMENSION,
        )
        ordered = sorted(response.data, key=lambda item: item.index)
        if [item.index for item in ordered] != list(range(len(indices))):
            raise RuntimeError('Embedding API returned mismatched indices.')
        arr = np.asarray([item.embedding for item in ordered], dtype=np.float32)
        if arr.shape != (len(indices), EMBEDDING_DIMENSION) or not np.isfinite(arr).all():
            raise RuntimeError('Embedding API returned invalid vectors.')
        return indices, arr, int(response.usage.total_tokens)

    batch_list = list(_make_batches(token_inputs))
    with OpenAI(api_key=api_key, timeout=45, max_retries=2) as client:
        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            futures = [pool.submit(_run_batch, client, indices) for indices in batch_list]
            for future in as_completed(futures):
                indices, arr, used = future.result()
                vectors[indices] = arr
                total_tokens += used
    return vectors, total_tokens


def extract_features(articles, *, api_key, nlp=None, tokenizer=None, max_workers=4):
    """기사 목록({'title', 'body'})에서 6개 품질 피처와 사용 토큰 수를 계산합니다."""
    if not articles:
        return [], 0

    if nlp is None:
        import spacy
        nlp = spacy.load('en_core_web_sm', disable=['ner', 'tagger', 'lemmatizer', 'attribute_ruler'])
    if tokenizer is None:
        import tiktoken
        tokenizer = tiktoken.get_encoding('cl100k_base')

    bodies = [article.get('body') or '' for article in articles]
    titles = [article.get('title') or '' for article in articles]
    all_sentences = _split_sentences(bodies, nlp)

    unique_inputs = {}
    token_list = []

    def _register(text):
        tokens = tuple(tokenizer.encode_ordinary(text)[:MAX_TOKENS_PER_INPUT])
        if not tokens:
            tokens = tuple(tokenizer.encode_ordinary(' '))
        if tokens not in unique_inputs:
            unique_inputs[tokens] = len(token_list)
            token_list.append(list(tokens))
        return unique_inputs[tokens]

    doc_maps = []
    for index, (title, parts) in enumerate(zip(titles, all_sentences)):
        embedded_parts = parts[:MAX_SENTENCES]
        if not compact(title) or not embedded_parts:
            doc_maps.append(None)
            continue
        doc_maps.append({
            'title_index': _register(redact(title)),
            'sentence_indices': [_register(text) for text in embedded_parts],
            'embedded_parts': embedded_parts,
            'sentence_count': len(parts),
        })

    raw_vectors, total_tokens = _embed_tokens(token_list, api_key, max_workers=max_workers)
    if len(raw_vectors):
        vectors_f64 = raw_vectors.astype(np.float64)
        norms = np.linalg.norm(vectors_f64, axis=1, keepdims=True)
        if not np.isfinite(norms).all() or np.any(norms == 0):
            raise ValueError('Invalid embedding vector norm encountered.')
        unit_vectors = vectors_f64 / norms
    else:
        unit_vectors = np.empty((0, EMBEDDING_DIMENSION), dtype=np.float64)

    feature_rows = []
    for article, title, body, doc in zip(articles, titles, bodies, doc_maps):
        if doc is None:
            feature_rows.append(None)
            continue
        title_vec = unit_vectors[doc['title_index']]
        sent_vecs = unit_vectors[doc['sentence_indices']]
        similarities = np.clip(sent_vecs @ title_vec, -1.0, 1.0)

        centroid = sent_vecs.mean(axis=0)
        centroid_norm = float(np.linalg.norm(centroid))
        centroid_cosine = float(np.clip((centroid @ title_vec) / centroid_norm, -1.0, 1.0))

        title_norm = normalize_text(redact(title))
        query_ngrams = _trigrams(title_norm)
        if query_ngrams:
            normalized_sents = [normalize_text(sent) for sent in doc['embedded_parts']]
            trigram_cov = max(
                (
                    len(query_ngrams & _trigrams(sent)) / len(query_ngrams)
                    for sent in normalized_sents
                    if not _same_title(sent, title_norm)
                ),
                default=0.0,
            )
        else:
            trigram_cov = 0.0

        feature_rows.append({
            'sim_max': float(similarities.max()),
            'sim_top3': float(np.sort(similarities)[-3:].mean()),
            'centroid_cosine': centroid_cosine,
            'sentence_count': int(doc['sentence_count']),
            'title_non_echo_sentence_trigram_coverage': float(trigram_cov),
            'body_characters': int(len(compact(body))),
        })

    return feature_rows, total_tokens
