"""本地模型桩（AML 评分卡）的确定性行为测试。

桩不是语言模型，但「判定包含规则 / 答案抽取 / 弃答」是评分卡口径的一部分，
需要回归锁定（deploy/eval/local_llm_stub.py）。
"""

from __future__ import annotations

import importlib.util
from pathlib import Path

_PATH = Path(__file__).resolve().parents[2] / "deploy" / "eval" / "local_llm_stub.py"
_spec = importlib.util.spec_from_file_location("local_llm_stub", _PATH)
assert _spec is not None and _spec.loader is not None
stub = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(stub)

ANSWER_PROMPT_HEAD = "You are asked to answer a question based on your memories of a conversation."


def _answer_prompt(memories: str, question: str) -> str:
    return (
        ANSWER_PROMPT_HEAD
        + "\n<memories>\nMemories for user User:\n"
        + memories
        + "\n</memories>\nQuestion: "
        + question
        + "\nAnswer with the shortest correct phrase or sentence. No preamble, no fluff:"
    )


def _judge_prompt(question: str, gold: str, generated: str) -> str:
    return (
        "Your task is to label an answer as 'CORRECT' or 'WRONG' given: "
        "(1) a question, (2) a gold (ground truth) answer, (3) a generated answer.\n"
        f"Question: {question}\nGold answer: {gold}\nGenerated answer: {generated}\n\n"
        "First, provide a short (one sentence) explanation of your reasoning, then finish with "
        "CORRECT or WRONG."
    )


def test_judge_inclusion_rule() -> None:
    assert '"CORRECT"' in stub.judge_answer(
        _judge_prompt("What degree?", "Business Administration", "Business Administration.")
    )
    assert '"WRONG"' in stub.judge_answer(
        _judge_prompt("What degree?", "Business Administration", "Computer Science")
    )
    # 列表：全部包含才算正确
    assert '"CORRECT"' in stub.judge_answer(
        _judge_prompt("Hobbies?", "reading and hiking", "You enjoy reading and hiking.")
    )
    assert '"WRONG"' in stub.judge_answer(
        _judge_prompt("Hobbies?", "reading and hiking", "You enjoy reading.")
    )


def test_judge_abstention_accepts_explicit_decline() -> None:
    gold = "You did not mention this information. You mentioned your cat Luna but not your hamster."
    assert '"CORRECT"' in stub.judge_answer(
        _judge_prompt("What is my hamster's name?", gold, "You did not mention a hamster.")
    )
    assert '"WRONG"' in stub.judge_answer(
        _judge_prompt("What is my hamster's name?", gold, "Your hamster is called Fluffy.")
    )


def test_answer_structured_extraction() -> None:
    memories = (
        "[2023/05/20 (Sat) 02:21] user: I graduated with a degree in Business Administration,"
        " which has helped me in my new role.\n"
        "[2023/05/21 (Sun) 09:27] user: I started learning to play the guitar last month."
    )
    prompt = _answer_prompt(memories, "What degree did I graduate with?")
    assert stub.answer(prompt) == "Business Administration"


def test_answer_date_extraction() -> None:
    memories = (
        "[2023/05/20 (Sat) 02:21] user: I moved to Vienna on 7 May 2023 for my new job."
    )
    prompt = _answer_prompt(memories, "When did I move to Vienna?")
    assert "7 May 2023" in stub.answer(prompt)


def test_answer_abstains_without_memories() -> None:
    prompt = _answer_prompt("", "What is my hamster's name?")
    assert stub.answer(prompt) == "unanswerable"
