from collections.abc import Iterable
import string

from pyspark import SparkContext


Book = tuple[str, str]  # This is (file_path, all of the contents)
WordPair = tuple[str, str]  # this is (word_inside_file, filename)


def remove_punctuation(book: Book) -> Book:
    return book[0], book[1].translate(
        str.maketrans(string.punctuation, " " * len(string.punctuation))
    )


def lowercase(book: Book) -> Book:
    return book[0], book[1].lower()


def build_book_unique_index(book: Book) -> Iterable[WordPair]:
    seen = set()

    for word in book[1].split():
        if word in seen:
            continue

        seen.add(word)

        yield (word, book[0])


def main():
    sc = SparkContext(appName="assignment_2")
    books = sc.wholeTextFiles("/data/doina/Gutenberg-books/30000-0.txt")

    word_pairs = (
        books.map(remove_punctuation).map(lowercase).flatMap(build_book_unique_index)
    )

    print(word_pairs.filter(lambda pair: pair[0] == "hello").collect())

    sc.stop()


if __name__ == "__main__":
    main()
