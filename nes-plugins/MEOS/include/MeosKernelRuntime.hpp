/*
    Licensed under the Apache License, Version 2.0 (the "License");
    you may not use this file except in compliance with the License.
    You may obtain a copy of the License at

        https://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing, software
    distributed under the License is distributed on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    See the License for the specific language governing permissions and
    limitations under the License.
*/

#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <memory>
#include <string>
#include <vector>
#include <DataTypes/ExtensionType.hpp>
#include <ErrorHandling.hpp>
#include <MEOSWrapper.hpp>

/// What the generated MEOS kernels share: reading an argument a MeosPhysicalFunction hands over, and
/// answering in the form it reads back. A variable-sized argument points at the Argument naming its
/// bytes where the record keeps them; a number points at the slot it is written in.
namespace NES::MeosRuntime
{

/// MEOS initialized once for the process, as the plugin's wrapper initializes it
inline void initialized()
{
    static const bool done = []
    {
        MEOS::Meos::ensureMeosInitialized();
        return true;
    }();
    static_cast<void>(done);
}

/// A variable-sized argument as a MeosPhysicalFunction hands it over: the size and the address of its
/// bytes where the record keeps them, which the kernel reads and never copies back
struct Argument
{
    uint64_t size;
    const int8_t* content;
};

/// The length of the variable-sized value the reference names
inline uint32_t lengthOf(const int8_t* reference)
{
    Argument argument{};
    std::memcpy(&argument, reference, sizeof(argument));
    return static_cast<uint32_t>(argument.size);
}

/// The bytes of the variable-sized value the reference names
inline const int8_t* contentOf(const int8_t* reference)
{
    Argument argument{};
    std::memcpy(&argument, reference, sizeof(argument));
    return argument.content;
}

/// A MEOS value carried as its memory image, laid in memory malloc allocates, which aligns it for any type,
/// the binding's own block, freed with std::free; an empty value is no value
class Value
{
public:
    explicit Value(const int8_t* reference) : length(lengthOf(reference))
    {
        if (length > 0)
        {
            laid = std::malloc(length);
            std::memcpy(laid, contentOf(reference), length);
        }
    }

    Value(const Value&) = delete;
    Value& operator=(const Value&) = delete;

    ~Value() { std::free(laid); }

    [[nodiscard]] bool empty() const { return laid == nullptr; }

    /// The value, as MEOS takes it: some functions take their argument as a pointer to non-const
    [[nodiscard]] void* get() const { return laid; }

    /// The bytes of the value, a WKB or a string for a value carried in its codec's form
    [[nodiscard]] const uint8_t* bytes() const { return static_cast<const uint8_t*>(laid); }

    [[nodiscard]] size_t size() const { return length; }

private:
    uint32_t length;
    void* laid = nullptr;
};

/// The string a variable-sized argument holds
inline std::string text(const int8_t* reference)
{
    std::string value(lengthOf(reference), '\0');
    std::memcpy(value.data(), contentOf(reference), value.size());
    return value;
}

/// The number written in a slot
template <typename T>
T number(const int8_t* slot)
{
    T value;
    std::memcpy(&value, slot, sizeof(T));
    return value;
}

/// The answer of a kernel that writes its number in the slot of its result
inline int8_t* none()
{
    return nullptr;
}

/// The answer of no value, which a MeosPhysicalFunction reads as NULL: where MEOS answers no value, as the
/// result a PG wrapper returns NULL for (shape.nullableResult of the catalog), a null pointer or a value it
/// finds none of, MobilityDB answering NULL there
inline int8_t* absent()
{
    static int8_t marker;
    return &marker;
}

/// Raises the error MEOS reports for the call of the function: a failed call returns the error value of the
/// function with meos_errno set, which is no answer, as MobilityDB raises the error
inline void raised(const char* function)
{
    if (const int code = meos_errno(); code != 0)
    {
        meos_errno_reset();
        throw ArithmeticalError("MEOS function {} failed with error code {}", function, code);
    }
}

/// The answer of the size bytes at data, as a buffer malloc allocates: their length, then the bytes
inline int8_t* bytes(const void* data, const size_t size)
{
    auto* answer = static_cast<int8_t*>(std::malloc(sizeof(uint32_t) + size));
    const auto length = static_cast<uint32_t>(size);
    std::memcpy(answer, &length, sizeof(length));
    std::memcpy(answer + sizeof(uint32_t), data, size);
    return answer;
}

/// The answer of the memory image of a value MEOS allocated, which it frees
inline int8_t* image(void* value, const size_t size)
{
    if (value == nullptr)
    {
        return absent();
    }
    auto* answer = bytes(value, size);
    meos_free(value);
    return answer;
}

/// The answer of a string MEOS allocated, which it frees
inline int8_t* string(char* value)
{
    if (value == nullptr)
    {
        return absent();
    }
    auto* answer = bytes(value, std::strlen(value));
    meos_free(value);
    return answer;
}

/// The answer of a number, written in the slot the caller reads it from
template <typename T>
int8_t* number(int8_t* out, const T value)
{
    std::memcpy(out, &value, sizeof(T));
    return none();
}

/// The length an array states for a NULL element, which carries no bytes
constexpr uint32_t NULL_ELEMENT = std::numeric_limits<uint32_t>::max();

/// An array of MEOS values, as MobilityFlink's ARRAY of a value class carries it: the number of elements, then
/// each element's memory image after its length. Each element is laid in memory malloc allocates, as a Value
/// lays its value, and the C array of their addresses is the one MEOS takes beside its length. A NULL element of an
/// array of a SQL scalar is an error, but where MEOS reads one (nullableElements of the catalog), whose address is
/// null. An array of two dimensions, which a Grid reads, is an error here.
class Array
{
public:
    explicit Array(const int8_t* reference, const bool nullableElements = false) : length(lengthOf(reference))
    {
        if (length == 0)
        {
            return;
        }
        const int8_t* at = contentOf(reference);
        uint32_t count = 0;
        std::memcpy(&count, at, sizeof(count));
        at += sizeof(count);
        elements.reserve(count);
        for (uint32_t i = 0; i < count; ++i)
        {
            uint32_t size = 0;
            std::memcpy(&size, at, sizeof(size));
            at += sizeof(size);
            if (size == NULL_ELEMENT)
            {
                if (!nullableElements)
                {
                    refuse("null array element not allowed in this context");
                }
                elements.push_back(nullptr);
                sizes.push_back(size);
                continue;
            }
            void* laid = std::malloc(size);
            std::memcpy(laid, at, size);
            at += size;
            elements.push_back(laid);
            sizes.push_back(size);
        }
        if (at != contentOf(reference) + length)
        {
            refuse("The array must have one dimension");
        }
    }

    Array(const Array&) = delete;
    Array& operator=(const Array&) = delete;

    ~Array()
    {
        release();
        for (void* value : read)
        {
            if (value != nullptr)
            {
                meos_free(value);
            }
        }
    }

    /// An array carried in no bytes is no value; an array of no element is a value
    [[nodiscard]] bool empty() const { return length == 0; }

    /// The C array of the elements, as MEOS takes it
    [[nodiscard]] void** get() { return elements.data(); }

    [[nodiscard]] int count() const { return static_cast<int>(elements.size()); }

    /// The elements laid end to end, each the size of the struct MEOS reads, as the contiguous C array of
    /// structs it takes (spanset_make reads Span *spans), as JMEOS's MeosSqlRuntime#structs copies the first
    /// size bytes of each decoded value into it; an element shorter than the struct leaves the rest zero
    [[nodiscard]] void* structs(const size_t size)
    {
        laid.assign(elements.size() * size, std::byte{0});
        for (size_t i = 0; i < elements.size(); ++i)
        {
            std::memcpy(laid.data() + i * size, elements[i], std::min<size_t>(size, sizes[i]));
        }
        return laid.data();
    }

    /// The C array of the values the reader makes of each element, a string, as MEOS takes an array of texts
    /// (text **, each made by the reader the catalog states for the element, text_in), as JMEOS's
    /// MeosSqlRuntime#texts makes them; the values, which MEOS returns, are freed with meos_free with the array. A
    /// NULL element is a null pointer
    template <typename Reader>
    [[nodiscard]] void** texts(Reader reader)
    {
        for (size_t i = 0; i < elements.size(); ++i)
        {
            if (sizes[i] == NULL_ELEMENT)
            {
                read.push_back(nullptr);
                continue;
            }
            const std::string terminated(static_cast<const char*>(elements[i]), sizes[i]);
            read.push_back(reader(terminated.c_str()));
        }
        return read.data();
    }

    /// The values the decoder makes of each element, its bytes, laid end to end as #structs lays its structs, the
    /// contiguous C array of the values MEOS takes by value (h3indexset_make reads uint64_t *values, each made by
    /// h3index_from_wkb), as JMEOS's MeosSqlRuntime#longs lays the decoded cells end to end
    template <typename T, typename Decoder>
    [[nodiscard]] void* values(Decoder decode)
    {
        laid.assign(elements.size() * sizeof(T), std::byte{0});
        for (size_t i = 0; i < elements.size(); ++i)
        {
            const T value = decode(static_cast<const uint8_t*>(elements[i]), static_cast<size_t>(sizes[i]));
            std::memcpy(laid.data() + i * sizeof(T), &value, sizeof(T));
        }
        return laid.data();
    }

private:
    void release()
    {
        for (void* element : elements)
        {
            std::free(element);
        }
        elements.clear();
    }

    /// Raises the error of an array the function does not take, the elements laid freed here, since the destructor
    /// of an object whose constructor throws does not run
    [[noreturn]] void refuse(const char* reason)
    {
        release();
        throw ArithmeticalError("{}", reason);
    }

    uint32_t length;
    std::vector<void*> elements;
    std::vector<uint32_t> sizes;
    std::vector<std::byte> laid;
    std::vector<void*> read;
};

/// An array of a SQL scalar of one or two dimensions, an array of one dimension being a single row, as MobilityDB's
/// raster_block_extract reads the values and the flags of a block of pixels. The bytes are those an Array reads, the
/// number of rows after the elements of a two-dimensional one.
class Grid
{
public:
    explicit Grid(const int8_t* reference) : length(lengthOf(reference))
    {
        if (length == 0)
        {
            return;
        }
        const int8_t* at = contentOf(reference);
        const int8_t* end = at + length;
        uint32_t count = 0;
        std::memcpy(&count, at, sizeof(count));
        at += sizeof(count);
        if (count == 0)
        {
            throw ArithmeticalError("An array of values of a block has one or two dimensions, not 0");
        }
        elements.reserve(count);
        sizes.reserve(count);
        for (uint32_t i = 0; i < count; ++i)
        {
            uint32_t size = 0;
            std::memcpy(&size, at, sizeof(size));
            at += sizeof(size);
            elements.push_back(at);
            sizes.push_back(size);
            at += size == NULL_ELEMENT ? 0 : size;
        }
        if (at != end)
        {
            std::memcpy(&height, at, sizeof(height));
        }
    }

    /// An array carried in no bytes is no value
    [[nodiscard]] bool empty() const { return length == 0; }

    [[nodiscard]] int rows() const { return static_cast<int>(height); }

    [[nodiscard]] int columns() const { return count() / rows(); }

    [[nodiscard]] int count() const { return static_cast<int>(elements.size()); }

    /// The elements row by row, each the size of the C value MEOS reads, a NULL one laid as zeros
    [[nodiscard]] void* values(const size_t size)
    {
        laid.assign(elements.size() * size, std::byte{0});
        for (size_t i = 0; i < elements.size(); ++i)
        {
            if (sizes[i] != NULL_ELEMENT)
            {
                std::memcpy(laid.data() + i * size, elements[i], std::min<size_t>(size, sizes[i]));
            }
        }
        return laid.data();
    }

    /// The C array true for each NULL element
    [[nodiscard]] const bool* nulls()
    {
        missing = std::make_unique<bool[]>(elements.size());
        for (size_t i = 0; i < elements.size(); ++i)
        {
            missing[i] = sizes[i] == NULL_ELEMENT;
        }
        return missing.get();
    }

private:
    uint32_t length;
    uint32_t height = 1;
    std::vector<const int8_t*> elements;
    std::vector<uint32_t> sizes;
    std::vector<std::byte> laid;
    std::unique_ptr<bool[]> missing;
};

/// The answer of the array of count values MEOS allocated, each written as the memory image of its size, then
/// freed with the array itself
template <typename Size>
int8_t* array(void** values, const int count, Size size)
{
    if (values == nullptr)
    {
        return absent();
    }
    std::vector<std::byte> carried(sizeof(uint32_t));
    const auto n = static_cast<uint32_t>(count);
    std::memcpy(carried.data(), &n, sizeof(n));
    for (int i = 0; i < count; ++i)
    {
        const auto length = static_cast<uint32_t>(size(values[i]));
        const auto at = carried.size();
        carried.resize(at + sizeof(length) + length);
        std::memcpy(carried.data() + at, &length, sizeof(length));
        std::memcpy(carried.data() + at + sizeof(length), values[i], length);
        meos_free(values[i]);
    }
    meos_free(values);
    return bytes(carried.data(), carried.size());
}

/// The answer of the contiguous C array of count structs MEOS allocated (spanset_spans answers Span *), each
/// written as the memory image of its size bytes, as JMEOS's #_setret_column reads element i at i times the size
/// #struct_layout gives the struct, then freed as one block
inline int8_t* structs(void* values, const int count, const size_t size)
{
    if (values == nullptr)
    {
        return absent();
    }
    std::vector<std::byte> carried(sizeof(uint32_t));
    const auto n = static_cast<uint32_t>(count);
    std::memcpy(carried.data(), &n, sizeof(n));
    const auto length = static_cast<uint32_t>(size);
    for (int i = 0; i < count; ++i)
    {
        const auto at = carried.size();
        carried.resize(at + sizeof(length) + length);
        std::memcpy(carried.data() + at, &length, sizeof(length));
        std::memcpy(carried.data() + at + sizeof(length), static_cast<const std::byte*>(values) + i * size, length);
    }
    meos_free(values);
    return bytes(carried.data(), carried.size());
}

/// The answer of the contiguous C array of count values MEOS allocated for an array of a SQL scalar carried as a T,
/// an element NULL where it is the value missing (clusterDBSCAN answers UINT32_MAX for a noise point), the others
/// converted to T; the C array is then freed
template <typename T, typename V>
int8_t* scalars(V* values, const int count, const V missing)
{
    if (values == nullptr)
    {
        return absent();
    }
    std::vector<std::byte> carried(sizeof(uint32_t));
    const auto n = static_cast<uint32_t>(count);
    std::memcpy(carried.data(), &n, sizeof(n));
    for (int i = 0; i < count; ++i)
    {
        const bool noValue = values[i] == missing;
        const auto length = noValue ? NULL_ELEMENT : static_cast<uint32_t>(sizeof(T));
        const auto at = carried.size();
        carried.resize(at + sizeof(length) + (noValue ? 0 : sizeof(T)));
        std::memcpy(carried.data() + at, &length, sizeof(length));
        if (not noValue)
        {
            const auto value = static_cast<T>(values[i]);
            std::memcpy(carried.data() + at + sizeof(length), &value, sizeof(T));
        }
    }
    meos_free(values);
    return bytes(carried.data(), carried.size());
}

/// The answer of the contiguous C array of count values MEOS allocated for an array of two dimensions of a SQL
/// scalar, each row as long as columns, an element NULL where nulls is true, in the bytes a Grid reads; the two C
/// arrays are then freed
inline int8_t* grid(void* values, bool* nulls, const int count, const int columns, const size_t size)
{
    if (values == nullptr or columns <= 0)
    {
        meos_free(nulls);
        meos_free(values);
        return absent();
    }
    std::vector<std::byte> carried(sizeof(uint32_t));
    const auto n = static_cast<uint32_t>(count);
    std::memcpy(carried.data(), &n, sizeof(n));
    for (int i = 0; i < count; ++i)
    {
        const bool missing = nulls != nullptr and nulls[i];
        const auto length = missing ? NULL_ELEMENT : static_cast<uint32_t>(size);
        const auto at = carried.size();
        carried.resize(at + sizeof(length) + (missing ? 0 : size));
        std::memcpy(carried.data() + at, &length, sizeof(length));
        if (not missing)
        {
            std::memcpy(carried.data() + at + sizeof(length), static_cast<const std::byte*>(values) + i * size, size);
        }
    }
    const auto rows = static_cast<uint32_t>(count / columns);
    const auto at = carried.size();
    carried.resize(at + sizeof(rows));
    std::memcpy(carried.data() + at, &rows, sizeof(rows));
    meos_free(nulls);
    meos_free(values);
    return bytes(carried.data(), carried.size());
}

/// The answer of the array of count texts MEOS allocated (text **), each carried as the string the writer gives
/// it, as Array#Texts reads one back, then freed with the array itself, as JMEOS's #_setret_column reads text_out
/// of each element of a text array; the writer of an array of strings (char **) gives the element itself
template <typename Writer>
int8_t* texts(void** values, const int count, Writer write)
{
    if (values == nullptr)
    {
        return absent();
    }
    std::vector<std::byte> carried(sizeof(uint32_t));
    const auto n = static_cast<uint32_t>(count);
    std::memcpy(carried.data(), &n, sizeof(n));
    for (int i = 0; i < count; ++i)
    {
        char* written = write(values[i]);
        const auto length = static_cast<uint32_t>(written == nullptr ? 0 : std::strlen(written));
        const auto at = carried.size();
        carried.resize(at + sizeof(length) + length);
        std::memcpy(carried.data() + at, &length, sizeof(length));
        if (length > 0)
        {
            std::memcpy(carried.data() + at + sizeof(length), written, length);
        }
        if (written != values[i])
        {
            meos_free(written);
        }
        meos_free(values[i]);
    }
    meos_free(values);
    return bytes(carried.data(), carried.size());
}

/// The answer of a function answering rows of several columns, in the form ExtensionType::columns states: the number of
/// the rows, then the columns of each, each after its length, as #array carries the elements of an array after theirs
class Rows
{
public:
    explicit Rows(const int count) : carried(sizeof(uint32_t))
    {
        const auto n = static_cast<uint32_t>(count);
        std::memcpy(carried.data(), &n, sizeof(n));
    }

    /// The next column, of a variable-sized type, from the answer of a kernel over its value, which is freed
    void value(int8_t* answer)
    {
        if (answer == absent())
        {
            append(ExtensionType::nullLength, nullptr, 0);
            return;
        }
        if (answer == nullptr)
        {
            append(0, nullptr, 0);
            return;
        }
        uint32_t length = 0;
        std::memcpy(&length, answer, sizeof(length));
        append(length, answer + sizeof(length), length);
        std::free(answer);
    }

    /// The next column, of a fixed size, written in the slot by a kernel over its value
    template <typename T>
    void number(const int8_t* answer, const int8_t* slot)
    {
        append(answer == absent() ? ExtensionType::nullLength : static_cast<uint32_t>(sizeof(T)), slot, sizeof(T));
    }

    [[nodiscard]] int8_t* answer() const { return bytes(carried.data(), carried.size()); }

private:
    void append(const uint32_t length, const int8_t* data, const size_t size)
    {
        const auto at = carried.size();
        carried.resize(at + sizeof(length) + size);
        std::memcpy(carried.data() + at, &length, sizeof(length));
        if (size > 0)
        {
            std::memcpy(carried.data() + at + sizeof(length), data, size);
        }
    }

    std::vector<std::byte> carried;
};

/// The answer of the contiguous C array of count values MEOS allocated and passes by value (h3indexset_values
/// answers uint64_t *), each carried as the bytes the encoder writes of it, as a value of its type is carried and
/// as Array#values reads one back, then freed as one block, as JMEOS's #_setret_column encodes each cell
template <typename T, typename Encoder>
int8_t* encoded(T* values, const int count, Encoder encode)
{
    if (values == nullptr)
    {
        return absent();
    }
    std::vector<std::byte> carried(sizeof(uint32_t));
    const auto n = static_cast<uint32_t>(count);
    std::memcpy(carried.data(), &n, sizeof(n));
    for (int i = 0; i < count; ++i)
    {
        size_t size = 0;
        uint8_t* written = encode(values[i], &size);
        const auto length = static_cast<uint32_t>(written == nullptr ? 0 : size);
        const auto at = carried.size();
        carried.resize(at + sizeof(length) + length);
        std::memcpy(carried.data() + at, &length, sizeof(length));
        if (length > 0)
        {
            std::memcpy(carried.data() + at + sizeof(length), written, length);
        }
        meos_free(written);
    }
    meos_free(values);
    return bytes(carried.data(), carried.size());
}

/// NebulaStream's timestamp is a count of milliseconds from the Unix epoch, as its event times and window bounds are;
/// MEOS computes in TimestampTz. MEOS converts a TimestampTz to and from the microseconds from the Unix epoch
/// (timestamptz_to_unix_us, unix_us_to_timestamptz), as it does for every binding, so the boundary only scales
/// microseconds to milliseconds and every computation stays in TimestampTz.

/// The TimestampTz of a NebulaStream timestamp. A count whose microseconds exceed a 64-bit integer reaches MEOS as
/// the largest one, which MEOS refuses as out of range, rather than wrapped into a timestamp it would accept
inline TimestampTz timestamptz(const uint64_t milliseconds)
{
    constexpr auto most = static_cast<uint64_t>(std::numeric_limits<int64_t>::max() / 1000);
    const int64_t us = milliseconds > most ? std::numeric_limits<int64_t>::max() : static_cast<int64_t>(milliseconds) * 1000;
    return unix_us_to_timestamptz(us);
}

/// The NebulaStream timestamp of a TimestampTz, the microseconds below a millisecond dropped toward the past;
/// a TimestampTz before the Unix epoch has none and answers 0, as a number answering no value does
inline uint64_t milliseconds(const TimestampTz t)
{
    const int64_t us = timestamptz_to_unix_us(t);
    const int64_t floored = us / 1000 - ((us % 1000) < 0 ? 1 : 0);
    return floored < 0 ? 0 : static_cast<uint64_t>(floored);
}

}
