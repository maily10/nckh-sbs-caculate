#!/usr/bin/env python3
# -*- coding: utf-8 -*-
import argparse, json, math, os, re
import numpy as np, pandas as pd
from collections import Counter

# --- Tokenizer: ưu tiên underthesea, fallback regex ---
try:
    from underthesea import word_tokenize as vi_word_tokenize
    HAS_UNDERTHESEA = True
except Exception:
    HAS_UNDERTHESEA = False

def simple_tokenize(text: str):
    text = text.lower()
    text = re.sub(r'https?://\S+|www\.\S+',' ', text)
    text = re.sub(r'\S+@\S+',' ', text)
    text = re.sub(r"[^a-zàáạảãăắằặẳẵâấầậẩẫèéẹẻẽêếềệểễìíịỉĩòóọỏõôốồộổỗơớờợởỡùúụủũưứừựửữỳýỵỷỹđ\s\-]", " ", text)
    text = re.sub(r'\s+',' ', text).strip()
    return text.split()

def vn_tokenize(text: str):
    if HAS_UNDERTHESEA:
        return vi_word_tokenize(text, format="text").split()
    return simple_tokenize(text)

VN_STOP = set("và hoặc nhưng là thì mà được của các trong trên với từ cho như về tại đến để đã đang sẽ này kia việc hơn cũng khi nếu vì do tuy_nhiên vậy nên cái chúng tôi ta bạn anh chị em họ nó người nhiều ít mỗi mọi điều đây đó kia nào rồi vừa hầu_như gần_như".split())

BRAND_ALIASES = {
    r'\bviettel\s+group\b': 'viettel',
    r'\bviettel\s+telecom\b': 'viettel',
    r'\bviettel\s+global\b': 'viettel',
    r'\btập_đoàn\s+viettel\b': 'viettel',
    r'\bmilitary\s+industry\s+and\s+telecoms\s+group\b': 'viettel',
    r'\bmitg\b': 'viettel',
    r'\bviettel\b': 'viettel',
}

PEER_BRANDS = [
    'mobifone','vinaphone','vnpt','fpt','fpt_telecom','vietnammobile',
    'samsung','huawei','nokia','ericsson','viettel_post','viettelpay','viettelmoney'
]

def normalize_brand_tokens(tokens, brand='viettel'):
    joined = ' '.join(tokens)
    for pat, repl in BRAND_ALIASES.items():
        joined = re.sub(pat, repl, joined)
    return joined.split()

def remove_stopwords(tokens):
    return [t for t in tokens if (t not in VN_STOP and len(t) > 1)]

def sliding_windows(seq, window_size=5):
    for i in range(len(seq) - window_size + 1):
        yield seq[i:i+window_size]

def build_cooc_graph(docs, window_size=5, min_count=2):
    tf, edges = Counter(), Counter()
    for toks in docs:
        tf.update(toks)
        for win in sliding_windows(toks, window_size):
            for i in range(len(win)):
                for j in range(i+1, len(win)):
                    u, v = sorted((win[i], win[j]))
                    if u != v:
                        edges[(u, v)] += 1
    edges = Counter({k:v for k,v in edges.items() if v >= min_count})
    return edges, tf

def strength_centrality_for(node, edges):
    return sum(w for (u,v), w in edges.items() if u==node or v==node)

def shannon_entropy_distribution(counts):
    total = sum(counts)
    if total == 0: return 0.0
    ent = 0.0
    for c in counts:
        if c>0:
            p = c/total
            ent -= p * math.log(p + 1e-12)
    return ent

def zscore(x, arr):
    mu = float(np.mean(arr)); sigma = float(np.std(arr))
    if sigma == 0: sigma = 1.0
    return (x - mu) / sigma

def compute_sbs(df, brand='viettel', window_size=5, min_edge_count=2, top_k=30):
    # 1) Tokenize + chuẩn hóa
    tokenized = []
    for _, row in df.iterrows():
        text = ' '.join([str(row.get('title','')), str(row.get('text',''))])
        toks = vn_tokenize(text)
        toks = normalize_brand_tokens(toks, brand=brand)
        toks = remove_stopwords(toks)
        tokenized.append(toks)

    # 2) Prevalence
    brand_counts = [sum(1 for t in toks if t == brand) for toks in tokenized]
    total_tokens = [len(toks) for toks in tokenized]
    rel_freq = [bc / (tt+1e-9) for bc, tt in zip(brand_counts, total_tokens)]
    agg_prev = sum(brand_counts) / (sum(total_tokens)+1e-9)

    # prev_z baseline = các từ phổ biến (TF >= 3)
    token_tf = Counter(t for toks in tokenized for t in toks)
    top_terms = [w for w, c in token_tf.items() if c >= 3]
    prev_all = []
    for w in top_terms:
        counts_w = [sum(1 for t in toks if t == w) for toks in tokenized]
        rel_w = [cw / (tt + 1e-9) for cw, tt in zip(counts_w, total_tokens)]
        prev_all.append(float(np.mean(rel_w)))
    prev_z = zscore(float(np.mean(rel_freq)), prev_all or [0.0])

    # 3) Diversity
    diversity = shannon_entropy_distribution(brand_counts)
    diversity_vals = []
    for peer in set(PEER_BRANDS + [brand]):
        peer_counts = [sum(1 for t in toks if t == peer) for toks in tokenized]
        diversity_vals.append(shannon_entropy_distribution(peer_counts))
    div_z = zscore(diversity, diversity_vals or [0.0])

    # 4) Connectivity
    edges, tf = build_cooc_graph(tokenized, window_size=window_size, min_count=min_edge_count)
    conn_strength = strength_centrality_for(brand, edges)
    candidate_nodes = [w for w,c in tf.items() if c >= 3]
    conn_all = [strength_centrality_for(w, edges) for w in candidate_nodes] or [0.0]
    conn_z = zscore(conn_strength, conn_all)

    # 5) Tổng hợp
    sbs = float(np.mean([prev_z, div_z, conn_z]))

    # 6) Ngữ cảnh xung quanh brand
    from collections import Counter as C
    context_counter = C()
    window_context = 6
    for toks in tokenized:
        for i, t in enumerate(toks):
            if t == brand:
                left = max(0, i-window_context)
                right = min(len(toks), i+window_context+1)
                context_counter.update([w for w in toks[left:right] if w != brand])
    top_context = context_counter.most_common(top_k)

    report = {
        'brand': brand,
        'n_docs': int(len(df)),
        'agg_prevalence': float(agg_prev),
        'diversity_entropy': float(diversity),
        'connectivity_strength': float(conn_strength),
        'z_prev': float(prev_z),
        'z_div': float(div_z),
        'z_conn': float(conn_z),
        'SBS': float(sbs),
        'top_context_terms': top_context[:50],
    }
    return report, edges, tokenized, top_context

def save_edges(edges, path):
    rows = [{'u': u, 'v': v, 'weight': w} for (u,v), w in edges.items()]
    pd.DataFrame(rows).to_csv(path, index=False)

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--csv', required=True, help='Đường dẫn file CSV chứa dữ liệu (cần có cột text)')
    ap.add_argument('--brand', default='viettel')
    ap.add_argument('--window', type=int, default=5)
    ap.add_argument('--min_edge', type=int, default=2)
    args = ap.parse_args()

    # Đọc dữ liệu từ file CSV
    df = pd.read_csv(args.csv)
    keep = [c for c in ['id','text'] if c in df.columns]
    if 'text' not in keep:
        raise SystemExit("File CSV cần có cột 'text'.")
    df = df[keep].fillna('')

    report, edges, tokenized, top_context = compute_sbs(
        df, brand=args.brand, window_size=args.window, min_edge_count=args.min_edge
    )

    os.makedirs('sbs_output', exist_ok=True)
    with open('sbs_output/sbs_report.json','w',encoding='utf-8') as f:
        json.dump(report, f, ensure_ascii=False, indent=2)
    save_edges(edges, 'sbs_output/cooc_edges.csv')
    pd.DataFrame({
        'id': df['id'] if 'id' in df.columns else range(len(df)),
        'tokens': [' '.join(t) for t in tokenized]
    }).to_csv('sbs_output/tokens_per_doc.csv', index=False, encoding='utf-8')
    pd.DataFrame(top_context, columns=['term','count']).to_csv('sbs_output/top_context_terms.csv', index=False)

    print('=== SBS REPORT ===')
    print('Brand:', report['brand'], '| Docs:', report['n_docs'])
    print('z_prev:', report['z_prev'], '| z_div:', report['z_div'], '| z_conn:', report['z_conn'])
    print('SBS:', report['SBS'])

if __name__ == '__main__':
    main()
