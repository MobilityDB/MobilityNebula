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

#include <Operators/UnnestLogicalOperator.hpp>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <ranges>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <DataTypes/DataTypeProvider.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Schema/Binder.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Serialization/LogicalFunctionReflection.hpp>
#include <Traits/Trait.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>
#include <fmt/format.h>
#include <fmt/ranges.h>
#include <folly/hash/Hash.h>
#include <ErrorHandling.hpp>

namespace NES
{
UnnestLogicalOperator::UnnestLogicalOperator(WeakLogicalOperator self, LogicalFunction array, Identifier alias, std::vector<Identifier> fields)
    : ManagedByOperator(std::move(self)), array(std::move(array)), alias(std::move(alias)), fields(std::move(fields))
{
}

UnnestLogicalOperator::UnnestLogicalOperator(
    WeakLogicalOperator self, LogicalOperator child, LogicalFunction array, Identifier alias, std::vector<Identifier> fields)
    : ManagedByOperator(std::move(self))
    , child(std::move(child))
    , array(std::move(array))
    , alias(std::move(alias))
    , fields(std::move(fields))
{
    inferLocalSchema();
}

TypedLogicalOperator<UnnestLogicalOperator> UnnestLogicalOperator::create(LogicalFunction array, Identifier alias, std::vector<Identifier> fields)
{
    return TypedLogicalOperator<UnnestLogicalOperator>{std::move(array), std::move(alias), std::move(fields)};
}

TypedLogicalOperator<UnnestLogicalOperator>
UnnestLogicalOperator::create(LogicalOperator child, LogicalFunction array, Identifier alias, std::vector<Identifier> fields)
{
    return TypedLogicalOperator<UnnestLogicalOperator>{std::move(child), std::move(array), std::move(alias), std::move(fields)};
}

std::string_view UnnestLogicalOperator::getName() const noexcept
{
    return NAME;
}

LogicalFunction UnnestLogicalOperator::getArray() const
{
    return array;
}

Identifier UnnestLogicalOperator::getAlias() const
{
    return alias;
}

std::vector<Identifier> UnnestLogicalOperator::getFields() const
{
    return fields;
}

bool UnnestLogicalOperator::operator==(const UnnestLogicalOperator& rhs) const
{
    return array == rhs.array && alias == rhs.alias && fields == rhs.fields && outputSchema == rhs.outputSchema
        && traitSet == rhs.traitSet;
};

std::string UnnestLogicalOperator::explain(ExplainVerbosity verbosity, OperatorId opId) const
{
    if (verbosity == ExplainVerbosity::Debug)
    {
        return fmt::format(
            "UNNEST(opId: {}, array: {}, alias: {}, fields: {}, traitSet: {})",
            opId,
            array.explain(verbosity),
            alias,
            fmt::join(fields, ", "),
            traitSet.explain(verbosity));
    }
    return fmt::format("UNNEST({} AS {}({}))", array.explain(verbosity), alias, fmt::join(fields, ", "));
}

void UnnestLogicalOperator::inferLocalSchema()
{
    PRECONDITION(child.has_value(), "Child not set when calling schema inference");
    const auto inputSchema = child->getOutputSchema();
    array = array.withInferredDataType(inputSchema);
    const auto arrayType = array.getDataType();
    if (not arrayType.isExtension() or (arrayType.extension->element == nullptr and arrayType.extension->columns.empty()))
    {
        throw CannotInferSchema("UNNEST takes an array, but got a value of type {}", arrayType);
    }
    std::vector<DataType> types;
    if (arrayType.extension->element != nullptr)
    {
        /// The element is a variable-sized value of the array's element type
        auto elementType = arrayType;
        elementType.extension = arrayType.extension->element;
        types.push_back(elementType);
    }
    /// A column of a row may be NULL
    for (const auto& column : arrayType.extension->columns)
    {
        types.push_back(DataTypeProvider::provideDataType(std::string{column}, DataType::NULLABLE::IS_NULLABLE));
    }
    if (types.size() != fields.size())
    {
        throw CannotInferSchema(
            "UNNEST of a {} gives {} fields, but {} names {}", arrayType, types.size(), alias, fields.size());
    }

    auto outputFields = unbind(inputSchema) | std::ranges::to<std::vector>();
    for (size_t field = 0; field < fields.size(); ++field)
    {
        outputFields.emplace_back(fields[field], types[field]);
    }
    auto outputSchemaOpt = Schema<UnqualifiedUnboundField, Unordered>::tryCreateCollisionFree(std::move(outputFields));
    if (!outputSchemaOpt.has_value())
    {
        throw CannotInferSchema(
            "A field of UNNEST collides with another: {}",
            Schema<UnqualifiedUnboundField, Unordered>::createCollisionString(outputSchemaOpt.error()));
    }
    outputSchema = std::move(outputSchemaOpt).value();
}

UnnestLogicalOperator UnnestLogicalOperator::withInferredSchema() const
{
    PRECONDITION(child.has_value(), "Child not set when calling schema inference");
    auto copy = *this;
    copy.child = copy.child->withInferredSchema();
    copy.inferLocalSchema();
    return copy;
}

TraitSet UnnestLogicalOperator::getTraitSet() const
{
    return traitSet;
}

UnnestLogicalOperator UnnestLogicalOperator::withTraitSet(TraitSet traitSet) const
{
    auto copy = *this;
    copy.traitSet = std::move(traitSet);
    return copy;
}

UnnestLogicalOperator UnnestLogicalOperator::withChildrenUnsafe(std::vector<LogicalOperator> children) const
{
    PRECONDITION(children.size() == 1, "Can only set exactly one child for unnest, got {}", children.size());
    auto copy = *this;
    copy.child = std::move(children.at(0));
    return copy;
}

UnnestLogicalOperator UnnestLogicalOperator::withChildren(std::vector<LogicalOperator> children) const
{
    PRECONDITION(children.size() == 1, "Can only set exactly one child for unnest, got {}", children.size());
    auto copy = *this;
    copy.child = std::move(children.at(0));
    copy.inferLocalSchema();
    return copy;
}

Schema<Field, Unordered> UnnestLogicalOperator::getOutputSchema() const
{
    INVARIANT(outputSchema.has_value(), "Accessed output schema before calling schema inference");
    return NES::bindToOperator(self.lock(), outputSchema.value());
}

std::vector<LogicalOperator> UnnestLogicalOperator::getChildren() const
{
    if (child.has_value())
    {
        return {*child};
    }
    return {};
}

LogicalOperator UnnestLogicalOperator::getChild() const
{
    PRECONDITION(child.has_value(), "Child not set when trying to retrieve child");
    return child.value();
}

Reflected Reflector<TypedLogicalOperator<UnnestLogicalOperator>>::operator()(
    const TypedLogicalOperator<UnnestLogicalOperator>& op, const ReflectionContext& context) const
{
    return context.reflect(
        detail::ReflectedUnnestLogicalOperator{
            .operatorId = op.getId(), .array = op->getArray(), .alias = op->getAlias(), .fields = op->getFields()});
}

Unreflector<TypedLogicalOperator<UnnestLogicalOperator>>::Unreflector(ContextType operatorMapping) : plan(std::move(operatorMapping))
{
}

TypedLogicalOperator<UnnestLogicalOperator>
Unreflector<TypedLogicalOperator<UnnestLogicalOperator>>::operator()(const Reflected& rfl, const ReflectionContext& context) const
{
    auto [id, array, alias, fields] = context.unreflect<detail::ReflectedUnnestLogicalOperator>(rfl);
    auto children = plan->getChildrenFor(id, context);
    if (children.size() != 1)
    {
        throw CannotDeserialize("UnnestLogicalOperator requires exactly one child, but got {}", children.size());
    }
    return UnnestLogicalOperator::create(children.at(0), array, alias, fields);
}
}

uint64_t std::hash<NES::UnnestLogicalOperator>::operator()(const NES::UnnestLogicalOperator& op) const noexcept
{
    auto hash = folly::hash::hash_combine(op.getArray(), op.getAlias());
    for (const auto& field : op.getFields())
    {
        hash = folly::hash::hash_combine(hash, field);
    }
    return hash;
}
