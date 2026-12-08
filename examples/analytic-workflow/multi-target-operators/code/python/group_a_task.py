"""Group A operator code for the multi-target example.

Shipped as a single .py file (not a .zip). The PythonOperator imports it as
``group_a_task.run``, which only works if deploy keeps the original filename.
"""


def run():
    message = (
        "Hello from group A: single-file PythonOperator code (multi-target example)"
    )
    print(message)
    return "group-a-ok"
