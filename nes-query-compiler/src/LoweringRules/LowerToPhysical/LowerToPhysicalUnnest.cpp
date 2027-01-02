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

#include <LoweringRules/LowerToPhysical/LowerToPhysicalUnnest.hpp>

#include <memory>
#include <utility>
#include <vector>

#include <Functions/FunctionProvider.hpp>
#include <LoweringRules/AbstractLoweringRule.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/UnnestLogicalOperator.hpp>
#include <Schema/Binder.hpp>
#include <Traits/FieldMappingTrait.hpp>
#include <Traits/MemoryLayoutTypeTrait.hpp>
#include <Util/SchemaFactory.hpp>
#include <ErrorHandling.hpp>
#include <LoweringRuleRegistry.hpp>
#include <PhysicalOperator.hpp>
#include <UnnestPhysicalOperator.hpp>

namespace NES
{

LoweringRuleResultSubgraph LowerToPhysicalUnnest::apply(LogicalOperator logicalOperator)
{
    const auto unnest = logicalOperator.getAs<UnnestLogicalOperator>();
    const auto array = QueryCompilation::FunctionProvider::lowerFunction(
        unnest->getArray(), *unnest->getChild()->getTraitSet().get<FieldMappingTrait>());
    const auto traitSet = logicalOperator.getTraitSet();

    /// The fields of the output its child does not have, each named as the field mapping names it
    std::vector<UnnestPhysicalOperator::Field> fields;
    for (const auto& name : unnest->getFields())
    {
        const auto field = unnest->getOutputSchema().getFieldByName(name);
        PRECONDITION(field.has_value(), "The output of UNNEST holds its field {}", name);
        const auto mapped = traitSet.get<FieldMappingTrait>()->getMapping(unbind(field.value()));
        PRECONDITION(mapped.has_value(), "The field {} of UNNEST was not in the field mapping", name);
        fields.emplace_back(mapped.value(), field->getDataType());
    }

    const auto memoryLayoutType = traitSet.get<MemoryLayoutTypeTrait>()->memoryLayout;
    const auto outputSchema = createPhysicalOutputSchema(traitSet);
    const auto inputSchema = createPhysicalOutputSchema(unnest->getChild()->getTraitSet());

    auto physicalOperator = UnnestPhysicalOperator(array, std::move(fields));
    const auto wrapper = std::make_shared<PhysicalOperatorWrapper>(
        physicalOperator,
        inputSchema,
        outputSchema,
        memoryLayoutType,
        memoryLayoutType,
        PhysicalOperatorWrapper::PipelineLocation::INTERMEDIATE);

    /// Creates a physical leaf for each logical leaf. Required, as this operator can have any number of sources.
    std::vector leaves(logicalOperator.getChildren().size(), wrapper);
    return {.root = wrapper, .leaves = {leaves}};
}
}
