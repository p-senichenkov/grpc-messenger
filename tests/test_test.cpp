#include "lib/foo.h"
#include "tests/assert.h"

MSG_TEST(TestTest) {
    ASSERT(messenger::Foo() > 3);
}

int main() {
    MSG_RUN_TEST(TestTest);
}
