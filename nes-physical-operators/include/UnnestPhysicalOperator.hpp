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

#include <optional>
#include <utility>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Interface/Record.hpp>
#include <PhysicalOperator.hpp>

namespace NES
{

/// Passes each record on once per element of the array its function answers, the element in the element field. An array
/// is variable-sized: the number of its elements, then the fields of each element one after the other, each after its
/// length (ExtensionType::columns), one field where the element is a value, so a variable-sized field refers to its bytes
/// where the array holds them. A null array, or one of no element, passes no record on.
class UnnestPhysicalOperator final : public PhysicalOperatorConcept
{
public:
    /// A field of the output and its data type
    struct Field
    {
        Record::RecordFieldIdentifier name;
        DataType type;
    };

    UnnestPhysicalOperator(PhysicalFunction array, std::vector<Field> fields) : array(std::move(array)), fields(std::move(fields)) { };
    void execute(ExecutionContext& ctx, Record& record) const override;

    [[nodiscard]] std::optional<PhysicalOperator> getChild() const override;
    void setChild(PhysicalOperator child) override;

private:
    const PhysicalFunction array;
    const std::vector<Field> fields;
    std::optional<PhysicalOperator> child;
};
}
