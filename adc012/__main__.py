import json
from .interleave import fixture
from .validation import cut_matrix


def main():
    messages = cut_matrix(fixture())
    print(json.dumps([{"channel": item.channel, "epoch": item.epoch,
                       "payload": item.payload.decode()} for item in messages], indent=2))


if __name__ == "__main__":
    main()
