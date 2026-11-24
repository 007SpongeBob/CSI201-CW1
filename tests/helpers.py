import copy


def bank_fixture():
    """Synthetic validation fixture, not claimed experimental evidence."""
    quizzes = []
    for index in range(2):
        quizzes.append({
            "quiz_id": f"quiz-{index}", "title": f"Quiz {index}", "description": "",
            "questions": [{"question_id": f"q-{index}-{i}", "text": "Test question?",
                           "options": dict(A="one", B="two", C="three", D="four"),
                           "answer": "A", "time_limit": 5, "points": 100}
                          for i in range(5)]})
    return copy.deepcopy({"schema_version": 1, "quizzes": quizzes})
