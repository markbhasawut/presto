/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "presto_cpp/main/connectors/PrestoToVeloxConnector.h"
#include "presto_cpp/main/connectors/PrestoToVeloxConnectorUtils.h"
#include "presto_cpp/main/types/PrestoToVeloxExpr.h"
#include "presto_cpp/main/types/TypeParser.h"
#include "presto_cpp/presto_protocol/connector/hive/HiveConnectorProtocol.h"
#include "presto_cpp/presto_protocol/connector/tpcds/TpcdsConnectorProtocol.h"
#include "presto_cpp/presto_protocol/connector/tpch/TpchConnectorProtocol.h"

#include <velox/type/fbhive/HiveTypeParser.h>
#include "velox/connectors/hive/HiveConnector.h"
#include "velox/connectors/hive/HiveConnectorSplit.h"
#include "velox/connectors/hive/HiveDataSink.h"
#include "velox/connectors/hive/TableHandle.h"
#include "velox/connectors/tpcds/TpcdsConnector.h"
#include "velox/connectors/tpcds/TpcdsConnectorSplit.h"
#include "velox/connectors/tpch/TpchConnector.h"
#include "velox/connectors/tpch/TpchConnectorSplit.h"
#include "velox/type/Filter.h"

namespace facebook::presto {
using namespace velox;

namespace {
std::unordered_map<std::string, std::unique_ptr<const PrestoToVeloxConnector>>&
connectors() {
  static std::
      unordered_map<std::string, std::unique_ptr<const PrestoToVeloxConnector>>
          connectors;
  return connectors;
}
} // namespace

void registerPrestoToVeloxConnector(
    std::unique_ptr<const PrestoToVeloxConnector> connector) {
  auto connectorName = connector->connectorName();
  auto connectorProtocol = connector->createConnectorProtocol();
  VELOX_CHECK(
      connectors().insert({connectorName, std::move(connector)}).second,
      "Connector {} is already registered",
      connectorName);
  protocol::registerConnectorProtocol(
      connectorName, std::move(connectorProtocol));
}

void unregisterPrestoToVeloxConnector(const std::string& connectorName) {
  connectors().erase(connectorName);
  protocol::unregisterConnectorProtocol(connectorName);
}

const PrestoToVeloxConnector& getPrestoToVeloxConnector(
    const std::string& connectorName) {
  auto it = connectors().find(connectorName);
  VELOX_CHECK(
      it != connectors().end(), "Connector {} not registered", connectorName);
  return *(it->second);
}

bool hasPrestoToVeloxConnector(const std::string& connectorName) {
  auto it = connectors().find(connectorName);
  return it != connectors().end();
}

std::unique_ptr<velox::connector::ConnectorSplit>
TpchPrestoToVeloxConnector::toVeloxSplit(
    const protocol::ConnectorId& catalogId,
    const protocol::ConnectorSplit* connectorSplit,
    const protocol::SplitContext* splitContext) const {
  auto tpchSplit =
      dynamic_cast<const protocol::tpch::TpchSplit*>(connectorSplit);
  VELOX_CHECK_NOT_NULL(
      tpchSplit, "Unexpected split type {}", connectorSplit->_type);
  return std::make_unique<connector::tpch::TpchConnectorSplit>(
      catalogId,
      splitContext->cacheable,
      tpchSplit->totalParts,
      tpchSplit->partNumber);
}

std::unique_ptr<velox::connector::ColumnHandle>
TpchPrestoToVeloxConnector::toVeloxColumnHandle(
    const protocol::ColumnHandle* column,
    const TypeParser& typeParser) const {
  auto tpchColumn =
      dynamic_cast<const protocol::tpch::TpchColumnHandle*>(column);
  VELOX_CHECK_NOT_NULL(
      tpchColumn, "Unexpected column handle type {}", column->_type);
  return std::make_unique<connector::tpch::TpchColumnHandle>(
      tpchColumn->columnName);
}

namespace {
std::shared_ptr<protocol::SpecialFormExpression> makeSpecialForm(
    protocol::Form form,
    std::vector<std::shared_ptr<protocol::RowExpression>> arguments) {
  auto expr = std::make_shared<protocol::SpecialFormExpression>();
  expr->form = form;
  expr->returnType = "boolean";
  expr->arguments = std::move(arguments);
  return expr;
}

// Returns the values of a domain that is a set of discrete values. Throws for
// any other shape (open or multi-value ranges, blacklists), so an unexpected
// predicate fails the query instead of returning wrong rows.
std::vector<std::shared_ptr<protocol::RowExpression>> toDiscreteValues(
    const protocol::tpch::TpchColumnHandle& column,
    const protocol::ValueSet& valueSet) {
  std::vector<std::shared_ptr<protocol::RowExpression>> values;
  auto addValue = [&](const protocol::Block& block) {
    auto constant = std::make_shared<protocol::ConstantExpression>();
    constant->type = column.type;
    constant->valueBlock = block;
    values.push_back(std::move(constant));
  };

  if (auto* rangeSet =
          dynamic_cast<const protocol::SortedRangeSet*>(&valueSet)) {
    for (const auto& range : rangeSet->ranges) {
      const bool singleValue = range.low.bound == protocol::Bound::EXACTLY &&
          range.high.bound == protocol::Bound::EXACTLY &&
          range.low.valueBlock != nullptr && range.high.valueBlock != nullptr &&
          range.low.valueBlock->data == range.high.valueBlock->data;
      VELOX_CHECK(
          singleValue,
          "Unsupported TPC-H pushed predicate on column {}: only sets of "
          "discrete values are supported",
          column.columnName);
      addValue(*range.low.valueBlock);
    }
    return values;
  }
  if (auto* equatable =
          dynamic_cast<const protocol::EquatableValueSet*>(&valueSet)) {
    VELOX_CHECK(
        equatable->whiteList,
        "Unsupported TPC-H pushed predicate on column {}: excluded values",
        column.columnName);
    for (const auto& entry : equatable->entries) {
      VELOX_CHECK_NOT_NULL(entry.block, "Missing value in TPC-H predicate");
      addValue(*entry.block);
    }
    return values;
  }
  VELOX_FAIL(
      "Unsupported TPC-H pushed predicate value set on column {}",
      column.columnName);
}

// The coordinator's TPC-H connector enforces predicates on
// orders.o_orderstatus, part.p_type and part.p_container itself: it drops them
// from the plan's filter and passes them in the table layout as a set of
// allowed values. Turn that layout predicate into a filter for the Velox TPC-H
// data source. Returns nullptr when the predicate doesn't restrict anything.
core::TypedExprPtr toTpchFilterExpression(
    const protocol::TupleDomain<std::shared_ptr<protocol::ColumnHandle>>&
        predicate,
    const VeloxExprConverter& exprConverter) {
  const auto alwaysFalse =
      std::make_shared<core::ConstantTypedExpr>(BOOLEAN(), variant(false));
  if (predicate.domains == nullptr) {
    // TupleDomain.none(): no row can match.
    return alwaysFalse;
  }

  std::vector<std::shared_ptr<protocol::RowExpression>> conjuncts;
  for (const auto& [columnHandle, domain] : *predicate.domains) {
    auto* column = dynamic_cast<const protocol::tpch::TpchColumnHandle*>(
        columnHandle.get());
    VELOX_CHECK_NOT_NULL(
        column, "Unexpected column handle type {}", columnHandle->_type);
    VELOX_CHECK_NOT_NULL(domain.values, "Missing value set");

    auto variable = std::make_shared<protocol::VariableReferenceExpression>();
    variable->name = column->columnName;
    variable->type = column->type;

    std::vector<std::shared_ptr<protocol::RowExpression>> values;
    if (auto* allOrNone = dynamic_cast<const protocol::AllOrNoneValueSet*>(
            domain.values.get())) {
      if (allOrNone->all) {
        // Any value is allowed. TPC-H data has no nulls, so a "not null"
        // restriction is a no-op as well.
        continue;
      }
    } else {
      values = toDiscreteValues(*column, *domain.values);
    }

    std::shared_ptr<protocol::RowExpression> conjunct;
    if (!values.empty()) {
      values.insert(values.begin(), variable);
      conjunct = makeSpecialForm(protocol::Form::IN, std::move(values));
    }
    if (domain.nullAllowed) {
      auto isNull = makeSpecialForm(protocol::Form::IS_NULL, {variable});
      conjunct = conjunct
          ? makeSpecialForm(protocol::Form::OR, {conjunct, isNull})
          : isNull;
    }
    if (conjunct == nullptr) {
      // No value and no null allowed.
      return alwaysFalse;
    }
    conjuncts.push_back(std::move(conjunct));
  }

  if (conjuncts.empty()) {
    return nullptr;
  }
  auto filter = conjuncts.size() == 1
      ? conjuncts[0]
      : makeSpecialForm(protocol::Form::AND, std::move(conjuncts));
  return exprConverter.toVeloxExpr(filter);
}
} // namespace

std::unique_ptr<velox::connector::ConnectorTableHandle>
TpchPrestoToVeloxConnector::toVeloxTableHandle(
    const protocol::TableHandle& tableHandle,
    const VeloxExprConverter& exprConverter,
    const TypeParser& typeParser) const {
  VELOX_CHECK_NOT_NULL(
      tableHandle.connectorTableLayout, "Missing table layout");
  auto tpchLayout =
      std::dynamic_pointer_cast<const protocol::tpch::TpchTableLayoutHandle>(
          tableHandle.connectorTableLayout);
  VELOX_CHECK_NOT_NULL(
      tpchLayout,
      "Unexpected layout type {}",
      tableHandle.connectorTableLayout->_type);
  return std::make_unique<connector::tpch::TpchTableHandle>(
      tableHandle.connectorId,
      tpch::fromTableName(tpchLayout->table.tableName),
      tpchLayout->table.scaleFactor,
      toTpchFilterExpression(tpchLayout->predicate, exprConverter));
}

std::unique_ptr<protocol::ConnectorProtocol>
TpchPrestoToVeloxConnector::createConnectorProtocol() const {
  return std::make_unique<protocol::tpch::TpchConnectorProtocol>();
}

std::unique_ptr<velox::connector::ConnectorSplit>
TpcdsPrestoToVeloxConnector::toVeloxSplit(
    const protocol::ConnectorId& catalogId,
    const protocol::ConnectorSplit* connectorSplit,
    const protocol::SplitContext* splitContext) const {
  auto tpcdsSplit =
      dynamic_cast<const protocol::tpcds::TpcdsSplit*>(connectorSplit);
  VELOX_CHECK_NOT_NULL(
      tpcdsSplit, "Unexpected split type {}", connectorSplit->_type);
  return std::make_unique<connector::tpcds::TpcdsConnectorSplit>(
      catalogId,
      splitContext->cacheable,
      tpcdsSplit->totalParts,
      tpcdsSplit->partNumber);
}

std::unique_ptr<velox::connector::ColumnHandle>
TpcdsPrestoToVeloxConnector::toVeloxColumnHandle(
    const protocol::ColumnHandle* column,
    const TypeParser& typeParser) const {
  auto tpcdsColumn =
      dynamic_cast<const protocol::tpcds::TpcdsColumnHandle*>(column);
  VELOX_CHECK_NOT_NULL(
      tpcdsColumn, "Unexpected column handle type {}", column->_type);
  return std::make_unique<connector::tpcds::TpcdsColumnHandle>(
      tpcdsColumn->columnName);
}

std::unique_ptr<velox::connector::ConnectorTableHandle>
TpcdsPrestoToVeloxConnector::toVeloxTableHandle(
    const protocol::TableHandle& tableHandle,
    const VeloxExprConverter& exprConverter,
    const TypeParser& typeParser) const {
  VELOX_CHECK_NOT_NULL(
      tableHandle.connectorTableLayout, "Missing table layout");
  auto tpcdsLayout =
      std::dynamic_pointer_cast<const protocol::tpcds::TpcdsTableLayoutHandle>(
          tableHandle.connectorTableLayout);
  VELOX_CHECK_NOT_NULL(
      tpcdsLayout,
      "Unexpected layout type {}",
      tableHandle.connectorTableLayout->_type);
  return std::make_unique<connector::tpcds::TpcdsTableHandle>(
      tableHandle.connectorId,
      tpcds::fromTableName(tpcdsLayout->table.tableName),
      tpcdsLayout->table.scaleFactor);
}

std::unique_ptr<protocol::ConnectorProtocol>
TpcdsPrestoToVeloxConnector::createConnectorProtocol() const {
  return std::make_unique<protocol::tpcds::TpcdsConnectorProtocol>();
}
} // namespace facebook::presto
