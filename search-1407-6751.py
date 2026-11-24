# Sina Shariati s3780481
# Ashkan Nikjouyan s3195716

# Output of time command (Since the exact duration of the code depends on the load on the cluster at the exact moment we submitted our spark job,
# we want to mention that our measurements are taken in: 24 Nov, 15: 16)
# real	0m26.423s
# user	0m21.994s
# sys	0m4.573s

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
    books = sc.wholeTextFiles("/data/doina/Gutenberg-books")

    reverse_index = (
        books.map(remove_punctuation).map(lowercase).flatMap(build_book_unique_index)
    )

    print(
        f"aurora is in: {reverse_index.filter(lambda pair: pair[0] == 'aurora').collect()}"
    )

    print(
        f"zenith is in: {reverse_index.filter(lambda pair: pair[0] == 'zenith').collect()}"
    )

    print(
        f"vampire is in: {reverse_index.filter(lambda pair: pair[0] == 'vampire').collect()}"
    )

    sc.stop()


if __name__ == "__main__":
    main()
