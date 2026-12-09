.PHONY: test demo bench fault-replay window-replay window-bench serve

test:
	PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

demo:
	PYTHONPATH=src python3 -m cone_crush_align.cli demo

bench:
	PYTHONPATH=src python3 -m cone_crush_align.cli bench --items 1500 --batch-size 50

fault-replay:
	PYTHONPATH=src python3 -m cone_crush_align.cli fault-replay

window-replay:
	PYTHONPATH=src python3 -m cone_crush_align.cli window-replay

window-bench:
	PYTHONPATH=src python3 -m cone_crush_align.cli window-bench --items 1000 --segment-size 50

serve:
	PYTHONPATH=src python3 -m cone_crush_align.cli serve --host 0.0.0.0 --port 8000
