// The FIX 4.4 table. Tag numbers, names, value types, enumerated values, the header and message field sets and the
// MsgType list were checked on 2026-11-28 against an independent FIX 4.4 data dictionary (the QuickFIX project's),
// field by field; an interop test against an independent FIX engine keeps checking them. Tags 9001 to 9005 are this
// gateway's own (user-defined range).
//
// The value lists are what this gateway accepts or writes, not the version's full lists (FixTable.h): Side 1 and 2,
// OrdType 1 to 4, TimeInForce 1, 3, 4 and 6, and so on; any other value of those tags is refused as incorrect (5).
//
// Required flags follow the gateway, not the version, in both directions. Stricter than 4.4: Symbol, OrderQty and
// TimeInForce on NewOrderSingle (no implicit Day, no CashOrderQty), Password on Logon, ResetSeqNumFlag on the
// gateway's Logon, Symbol on the ExecutionReport. Looser: ClOrdID on OrderStatusRequest (OrderID or ClOrdID, the
// application layer's rule), and every field this gateway ignores (Side and TransactTime on a cancel, for example).

#include "FixTable.h"

namespace openexchange { namespace gateway { namespace fix {

namespace {

using V = std::string_view;
constexpr FieldType S = FieldType::STRING;
constexpr FieldType C = FieldType::CHAR;
constexpr FieldType B = FieldType::BOOLEAN;
constexpr FieldType U = FieldType::UINT;
constexpr FieldType D = FieldType::DECIMAL;
constexpr FieldType T = FieldType::UTC_TIMESTAMP;
constexpr FieldPlace H = FieldPlace::HEADER;
constexpr FieldPlace Y = FieldPlace::BODY;
constexpr FieldPlace R = FieldPlace::TRAILER;

constexpr V EXEC_INST[] = { "6" };                 // Participate don't initiate (LIMIT_MAKER)
constexpr V HANDL_INST[] = { "1" };                // automated, no broker intervention
constexpr V ORD_STATUS[] = { "0", "1", "2", "4", "6", "8", "A", "C", "E" };
constexpr V ORD_TYPE[] = { "1", "2", "3", "4" };   // market, limit, stop, stop limit
constexpr V SIDE[] = { "1", "2" };                 // buy, sell
constexpr V TIME_IN_FORCE[] = { "1", "3", "4", "6" }; // GTC, IOC, FOK, GTD
constexpr V ENCRYPT_METHOD[] = { "0" };            // none
constexpr V CXL_REJ_REASON[] = { "0", "1", "99" }; // too late to cancel, unknown order, other
// broker option, unknown symbol, exchange closed, exceeds limit, too late to enter, duplicate order, unsupported order
// characteristic, incorrect quantity, other
constexpr V ORD_REJ_REASON[] = { "0", "1", "2", "3", "4", "6", "11", "13", "99" };
// new, canceled, replaced, rejected, pending new, expired, restated (a triggered stop included), trade, order status
constexpr V EXEC_TYPE[] = { "0", "4", "5", "8", "A", "C", "D", "F", "I" };
constexpr V SESSION_REJECT_REASON[] = { "0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12",
    "13", "14", "15", "16", "17", "99" };
constexpr V EXEC_RESTATEMENT_REASON[] = { "99" }; // other
// other, unknown ID, unsupported message type, application not available
constexpr V BUSINESS_REJECT_REASON[] = { "0", "1", "3", "4" };
constexpr V CXL_REJ_RESPONSE_TO[] = { "1" };        // order cancel request
constexpr V MASS_STATUS_REQ_TYPE[] = { "1", "7" };   // orders of a security, all orders
constexpr V TEST_MESSAGE_INDICATOR[] = { "N" };     // a test session is not offered

constexpr FieldDef FIELDS[] = {
    { 1, "Account", S, Y, {} },
    { 6, "AvgPx", D, Y, {} },
    { 7, "BeginSeqNo", U, Y, {} },
    { 8, "BeginString", S, H, {} },
    { 9, "BodyLength", U, H, {} },
    { 10, "CheckSum", S, R, {} },
    { 11, "ClOrdID", S, Y, {} },
    { 14, "CumQty", D, Y, {} },
    { 15, "Currency", S, Y, {} },
    { 16, "EndSeqNo", U, Y, {} },
    { 17, "ExecID", S, Y, {} },
    { 18, "ExecInst", FieldType::MULTIPLE_VALUE_STRING, Y, EXEC_INST },
    { 21, "HandlInst", C, Y, HANDL_INST },
    { 22, "SecurityIDSource", S, Y, {} },
    { 31, "LastPx", D, Y, {} },
    { 32, "LastQty", D, Y, {} },
    { 34, "MsgSeqNum", U, H, {} },
    { 35, "MsgType", S, H, {} },
    { 36, "NewSeqNo", U, Y, {} },
    { 37, "OrderID", S, Y, {} },
    { 38, "OrderQty", D, Y, {} },
    { 39, "OrdStatus", C, Y, ORD_STATUS },
    { 40, "OrdType", C, Y, ORD_TYPE },
    { 41, "OrigClOrdID", S, Y, {} },
    { 43, "PossDupFlag", B, H, {} },
    { 44, "Price", D, Y, {} },
    { 45, "RefSeqNum", U, Y, {} },
    { 48, "SecurityID", S, Y, {} },
    { 49, "SenderCompID", S, H, {} },
    { 50, "SenderSubID", S, H, {} },
    { 52, "SendingTime", T, H, {} },
    { 54, "Side", C, Y, SIDE },
    { 55, "Symbol", S, Y, {} },
    { 56, "TargetCompID", S, H, {} },
    { 57, "TargetSubID", S, H, {} },
    { 58, "Text", S, Y, {} },
    { 59, "TimeInForce", C, Y, TIME_IN_FORCE },
    { 60, "TransactTime", T, Y, {} },
    { 63, "SettlType", C, Y, {} },
    { 64, "SettlDate", FieldType::LOCAL_MKT_DATE, Y, {} },
    { 65, "SymbolSfx", S, Y, {} },
    { 66, "ListID", S, Y, {} },
    { 75, "TradeDate", FieldType::LOCAL_MKT_DATE, Y, {} },
    { 77, "PositionEffect", C, Y, {} },
    { 78, "NoAllocs", FieldType::NUM_IN_GROUP, Y, {} },
    { 89, "Signature", FieldType::DATA, R, {} },
    { 90, "SecureDataLen", U, H, {} },
    { 91, "SecureData", FieldType::DATA, H, {} },
    { 93, "SignatureLength", U, R, {} },
    { 95, "RawDataLength", U, Y, {} },
    { 96, "RawData", FieldType::DATA, Y, {} },
    { 97, "PossResend", B, H, {} },
    { 98, "EncryptMethod", U, Y, ENCRYPT_METHOD },
    { 99, "StopPx", D, Y, {} },
    { 100, "ExDestination", S, Y, {} },
    { 102, "CxlRejReason", U, Y, CXL_REJ_REASON },
    { 103, "OrdRejReason", U, Y, ORD_REJ_REASON },
    { 108, "HeartBtInt", U, Y, {} },
    { 110, "MinQty", D, Y, {} },
    { 111, "MaxFloor", D, Y, {} },
    { 112, "TestReqID", S, Y, {} },
    { 114, "LocateReqd", B, Y, {} },
    { 115, "OnBehalfOfCompID", S, H, {} },
    { 116, "OnBehalfOfSubID", S, H, {} },
    { 120, "SettlCurrency", S, Y, {} },
    { 121, "ForexReq", B, Y, {} },
    { 122, "OrigSendingTime", T, H, {} },
    { 123, "GapFillFlag", B, Y, {} },
    { 126, "ExpireTime", T, Y, {} },
    { 128, "DeliverToCompID", S, H, {} },
    { 129, "DeliverToSubID", S, H, {} },
    { 141, "ResetSeqNumFlag", B, Y, {} },
    { 142, "SenderLocationID", S, H, {} },
    { 143, "TargetLocationID", S, H, {} },
    { 144, "OnBehalfOfLocationID", S, H, {} },
    { 145, "DeliverToLocationID", S, H, {} },
    { 150, "ExecType", C, Y, EXEC_TYPE },
    { 151, "LeavesQty", D, Y, {} },
    { 152, "CashOrderQty", D, Y, {} },
    { 167, "SecurityType", S, Y, {} },
    { 168, "EffectiveTime", T, Y, {} },
    { 207, "SecurityExchange", S, Y, {} },
    { 210, "MaxShow", D, Y, {} },
    { 211, "PegOffsetValue", FieldType::FLOAT, Y, {} },
    { 212, "XmlDataLen", U, H, {} },
    { 213, "XmlData", FieldType::DATA, H, {} },
    { 229, "TradeOriginationDate", FieldType::LOCAL_MKT_DATE, Y, {} },
    { 232, "NoStipulations", FieldType::NUM_IN_GROUP, Y, {} },
    { 336, "TradingSessionID", S, Y, {} },
    { 347, "MessageEncoding", S, H, {} },
    { 354, "EncodedTextLen", U, Y, {} },
    { 355, "EncodedText", FieldType::DATA, Y, {} },
    { 369, "LastMsgSeqNumProcessed", U, H, {} },
    { 371, "RefTagID", U, Y, {} },
    { 372, "RefMsgType", S, Y, {} },
    { 373, "SessionRejectReason", U, Y, SESSION_REJECT_REASON },
    { 376, "ComplianceID", S, Y, {} },
    { 377, "SolicitedFlag", B, Y, {} },
    { 378, "ExecRestatementReason", U, Y, EXEC_RESTATEMENT_REASON },
    { 379, "BusinessRejectRefID", S, Y, {} },
    { 380, "BusinessRejectReason", U, Y, BUSINESS_REJECT_REASON },
    { 383, "MaxMessageSize", U, Y, {} },
    { 384, "NoMsgTypes", FieldType::NUM_IN_GROUP, Y, {} },
    { 385, "MsgDirection", C, Y, {} },
    { 386, "NoTradingSessions", FieldType::NUM_IN_GROUP, Y, {} },
    { 388, "DiscretionInst", C, Y, {} },
    { 389, "DiscretionOffsetValue", FieldType::FLOAT, Y, {} },
    { 423, "PriceType", U, Y, {} },
    { 427, "GTBookingInst", U, Y, {} },
    { 432, "ExpireDate", FieldType::LOCAL_MKT_DATE, Y, {} },
    { 434, "CxlRejResponseTo", C, Y, CXL_REJ_RESPONSE_TO },
    { 447, "PartyIDSource", C, Y, {} },
    { 448, "PartyID", S, Y, {} },
    { 452, "PartyRole", U, Y, {} },
    { 453, "NoPartyIDs", FieldType::NUM_IN_GROUP, Y, {} },
    { 460, "Product", U, Y, {} },
    { 464, "TestMessageIndicator", B, Y, TEST_MESSAGE_INDICATOR },
    { 516, "OrderPercent", FieldType::FLOAT, Y, {} },
    { 526, "SecondaryClOrdID", S, Y, {} },
    { 528, "OrderCapacity", C, Y, {} },
    { 529, "OrderRestrictions", FieldType::MULTIPLE_VALUE_STRING, Y, {} },
    { 544, "CashMargin", C, Y, {} },
    { 553, "Username", S, Y, {} },
    { 554, "Password", S, Y, {} },
    { 581, "AccountType", U, Y, {} },
    { 583, "ClOrdLinkID", S, Y, {} },
    { 584, "MassStatusReqID", S, Y, {} },
    { 585, "MassStatusReqType", U, Y, MASS_STATUS_REQ_TYPE },
    { 586, "OrigOrdModTime", T, Y, {} },
    { 625, "TradingSessionSubID", S, Y, {} },
    { 627, "NoHops", FieldType::NUM_IN_GROUP, H, {} },
    { 628, "HopCompID", S, H, {} },
    { 629, "HopSendingTime", T, H, {} },
    { 630, "HopRefID", U, H, {} },
    { 636, "WorkingIndicator", B, Y, {} },
    { 660, "AcctIDSource", U, Y, {} },
    { 789, "NextExpectedMsgSeqNum", U, Y, {} },
    { 790, "OrdStatusReqID", S, Y, {} },
    { 847, "TargetStrategy", U, Y, {} },
    { 854, "QtyType", U, Y, {} },
    { 911, "TotNumReports", U, Y, {} },
    { 912, "LastRptRequested", B, Y, {} },
    { 9001, "OeCancelOnDisconnect", B, Y, {} },
    { 9002, "OeOrderStatus", S, Y, {} },
    { 9003, "OeTradeID", U, Y, {} },
    { 9004, "OeEventSeq", U, Y, {} },
    { 9005, "OeResumeFromEventSeq", U, Y, {} },
};

// Uses (FixTable.h): USED and REFUSED (2, "not supported"). A message takes exactly the tags FIX 4.4 makes required
// for it plus the tags the gateway acts on; every other tag the version defines for it is refused. The 4.4 required
// sets (header 8, 9, 34, 35, 49, 52, 56; Logon 98, 108; TestRequest 112; ResendRequest 7, 16; Reject 45;
// SequenceReset 36; NewOrderSingle 11, 54, 40, 60; OrderCancelRequest 11, 41, 54, 60; OrderStatusRequest 11, 54;
// OrderMassStatusRequest 584, 585) are taken from the FIX 4.4 data dictionaries of QuickFIX (spec/FIX44.xml) and
// QuickFIX/J (quickfixj-messages-fix44 FIX44.xml). Both require the Instrument block on D, F and H; QuickFIX/J requires
// its Symbol (55), QuickFIX leaves it optional, and the gateway requires it. docs/api.md lists the accepted set of
// each message. A required tag the gateway does not act on (TransactTime: the core stamps the
// order; the cancel's and status request's Symbol and Side) is taken and checked for format, then not used.
constexpr Use X = Use::REFUSED;

// After 8, 9 and 35. Sub and location IDs of the sender and target, PossResend, the informational header tags and
// anything that names another party, carries data or a hop group are refused.
constexpr FieldRule HEADER[] = { { 49, true }, { 56, true }, { 34, true }, { 43, false }, { 52, true },
    { 122, false }, { 50, false, X }, { 57, false, X }, { 142, false, X }, { 143, false, X }, { 97, false, X },
    { 369, false, X }, { 347, false, X }, { 115, false, X }, { 116, false, X }, { 144, false, X }, { 128, false, X },
    { 129, false, X }, { 145, false, X }, { 90, false, X }, { 91, false, X }, { 212, false, X }, { 213, false, X },
    { 627, false, X }, { 628, false, X }, { 629, false, X }, { 630, false, X } };

// Session level. Logon differs by direction: the client's carries the credential and the gateway's does not. The
// session layer, not the table, answers a Logon without ResetSeqNumFlag (141 is optional here so that its absence
// reaches the session layer's own answer) and one carrying 9005. TestMessageIndicator is refused.
constexpr FieldRule LOGON_IN[] = { { 98, true }, { 108, true }, { 141, false }, { 553, false },
    { 554, true }, { 789, false }, { 9001, false }, { 9005, false }, { 464, false, X }, { 95, false, X },
    { 96, false, X }, { 383, false, X }, { 384, false, X }, { 372, false, X }, { 385, false, X } };
constexpr FieldRule LOGON_OUT[] = { { 98, true }, { 108, true }, { 141, true }, { 9001, false } };
constexpr FieldRule HEARTBEAT[] = { { 112, false } };
constexpr FieldRule TEST_REQUEST[] = { { 112, true } };
constexpr FieldRule RESEND_REQUEST[] = { { 7, true }, { 16, true } };
// A client's Reject and Logout take their 4.4 required tags only: nothing in the gateway acts on the reason, the
// referenced tag or MsgType, or the text, so those are refused. The gateway's own Reject and Logout carry them.
constexpr FieldRule REJECT_IN[] = { { 45, true }, { 371, false, X }, { 372, false, X }, { 373, false, X },
    { 58, false, X }, { 354, false, X }, { 355, false, X } };
constexpr FieldRule REJECT_OUT[] = { { 45, true }, { 371, false }, { 372, false }, { 373, false }, { 58, false } };
constexpr FieldRule SEQUENCE_RESET[] = { { 123, false }, { 36, true } };
constexpr FieldRule LOGOUT_IN[] = { { 58, false, X }, { 354, false, X }, { 355, false, X } };
constexpr FieldRule LOGOUT_OUT[] = { { 58, false } };

// Application, client to gateway. Price, StopPx and ExpireTime are optional here: whether the order type needs them
// is the application layer's decision (an ExecutionReport reject, not a session Reject). Account is used on every
// message that carries it: it must name the session's own user.
constexpr FieldRule NEW_ORDER_SINGLE[] = { { 11, true }, { 1, false }, { 18, false }, { 111, false }, { 55, true },
    { 54, true }, { 60, true }, { 38, true }, { 40, true }, { 44, false }, { 99, false }, { 59, true }, { 126, false },
    // refused: the client's own references and text, HandlInst (optional in 4.4)
    { 21, false, X }, { 58, false, X }, { 526, false, X }, { 583, false, X },
    // refused: execution, settlement, routing, instrument and reporting instructions this gateway cannot honour
    { 15, false, X }, { 22, false, X }, { 48, false, X }, { 63, false, X }, { 64, false, X }, { 65, false, X },
    { 75, false, X }, { 77, false, X }, { 78, false, X }, { 100, false, X }, { 110, false, X }, { 114, false, X },
    { 120, false, X }, { 121, false, X }, { 152, false, X }, { 167, false, X }, { 168, false, X }, { 207, false, X },
    { 210, false, X }, { 211, false, X }, { 229, false, X }, { 232, false, X }, { 376, false, X }, { 377, false, X },
    { 386, false, X }, { 388, false, X }, { 389, false, X }, { 423, false, X }, { 427, false, X }, { 432, false, X },
    { 453, false, X }, { 460, false, X }, { 516, false, X }, { 528, false, X }, { 529, false, X }, { 544, false, X },
    { 581, false, X }, { 660, false, X }, { 847, false, X }, { 854, false, X }, { 354, false, X },
    { 355, false, X } };
// The cancel acts on OrigClOrdID (or OrderID) alone. Symbol, Side and TransactTime are required by 4.4: taken, checked
// for format, not used; the optional quantity and instrument fields it would repeat are refused.
constexpr FieldRule ORDER_CANCEL_REQUEST[] = { { 41, true }, { 37, false }, { 11, true }, { 1, false },
    { 55, true }, { 54, true }, { 60, true }, { 38, false, X }, { 152, false, X }, { 48, false, X },
    { 22, false, X }, { 65, false, X }, { 167, false, X }, { 207, false, X }, { 460, false, X }, { 58, false, X },
    { 526, false, X }, { 583, false, X },
    // refused: a conditional cancel (OrigOrdModTime), a list, parties, compliance reporting
    { 66, false, X }, { 586, false, X }, { 453, false, X }, { 376, false, X }, { 516, false, X }, { 581, false, X },
    { 660, false, X }, { 354, false, X }, { 355, false, X } };
// ClOrdID, Symbol and Side are required by 4.4; OrderID is optional and, when present, selects the order.
constexpr FieldRule ORDER_STATUS_REQUEST[] = { { 37, false }, { 11, true }, { 790, false }, { 1, false },
    { 55, true }, { 54, true }, { 48, false, X }, { 22, false, X }, { 65, false, X }, { 167, false, X },
    { 207, false, X }, { 460, false, X }, { 526, false, X }, { 583, false, X },
    { 453, false, X }, { 660, false, X } };
// Symbol and Side select; any other selector would narrow the answer in a way this gateway does not apply.
constexpr FieldRule ORDER_MASS_STATUS_REQUEST[] = { { 584, true }, { 585, true }, { 55, false }, { 54, false },
    { 1, false }, { 22, false, X }, { 48, false, X }, { 65, false, X }, { 167, false, X }, { 207, false, X },
    { 336, false, X }, { 453, false, X }, { 460, false, X }, { 625, false, X }, { 660, false, X } };

// Application, gateway to client.
constexpr FieldRule EXECUTION_REPORT[] = { { 37, true }, { 11, false }, { 41, false }, { 17, true },
    { 150, true }, { 39, true }, { 636, false }, { 103, false }, { 378, false }, { 55, true }, { 54, true },
    { 38, false }, { 40, false }, { 44, false }, { 99, false }, { 111, false }, { 32, false }, { 31, false },
    { 151, true }, { 14, true }, { 6, true }, { 60, false }, { 58, false }, { 584, false }, { 911, false },
    { 912, false }, { 790, false }, { 9002, false }, { 9003, false }, { 9004, false } };
constexpr FieldRule ORDER_CANCEL_REJECT[] = { { 37, true }, { 11, true }, { 41, true }, { 39, true },
    { 434, true }, { 102, false }, { 58, false } };
constexpr FieldRule BUSINESS_MESSAGE_REJECT[] = { { 45, false }, { 372, true }, { 379, false },
    { 380, true }, { 58, false } };

constexpr MessageDef MESSAGES[] = {
    { "0", "Heartbeat", Direction::BOTH, HEARTBEAT },
    { "1", "TestRequest", Direction::BOTH, TEST_REQUEST },
    { "2", "ResendRequest", Direction::BOTH, RESEND_REQUEST },
    { "3", "Reject", Direction::IN, REJECT_IN },
    { "3", "Reject", Direction::OUT, REJECT_OUT },
    { "4", "SequenceReset", Direction::BOTH, SEQUENCE_RESET },
    { "5", "Logout", Direction::IN, LOGOUT_IN },
    { "5", "Logout", Direction::OUT, LOGOUT_OUT },
    { "A", "Logon", Direction::IN, LOGON_IN },
    { "A", "Logon", Direction::OUT, LOGON_OUT },
    { "D", "NewOrderSingle", Direction::IN, NEW_ORDER_SINGLE },
    { "F", "OrderCancelRequest", Direction::IN, ORDER_CANCEL_REQUEST },
    { "H", "OrderStatusRequest", Direction::IN, ORDER_STATUS_REQUEST },
    { "AF", "OrderMassStatusRequest", Direction::IN, ORDER_MASS_STATUS_REQUEST },
    { "8", "ExecutionReport", Direction::OUT, EXECUTION_REPORT },
    { "9", "OrderCancelReject", Direction::OUT, ORDER_CANCEL_REJECT },
    { "j", "BusinessMessageReject", Direction::OUT, BUSINESS_MESSAGE_REJECT },
};
// The gateway receives no ExecutionReport: an inbound 8 is an unsupported application message, as is every MsgType of
// MSG_TYPES without a definition for the direction.

constexpr Category SESSION = Category::SESSION;
constexpr Category APP = Category::APPLICATION;
constexpr MsgTypeDef MSG_TYPES[] = {
    { "0", "Heartbeat", SESSION },
    { "1", "TestRequest", SESSION },
    { "2", "ResendRequest", SESSION },
    { "3", "Reject", SESSION },
    { "4", "SequenceReset", SESSION },
    { "5", "Logout", SESSION },
    { "6", "IOI", APP },
    { "7", "Advertisement", APP },
    { "8", "ExecutionReport", APP },
    { "9", "OrderCancelReject", APP },
    { "A", "Logon", SESSION },
    { "B", "News", APP },
    { "C", "Email", APP },
    { "D", "NewOrderSingle", APP },
    { "E", "NewOrderList", APP },
    { "F", "OrderCancelRequest", APP },
    { "G", "OrderCancelReplaceRequest", APP },
    { "H", "OrderStatusRequest", APP },
    { "J", "AllocationInstruction", APP },
    { "K", "ListCancelRequest", APP },
    { "L", "ListExecute", APP },
    { "M", "ListStatusRequest", APP },
    { "N", "ListStatus", APP },
    { "P", "AllocationInstructionAck", APP },
    { "Q", "DontKnowTrade", APP },
    { "R", "QuoteRequest", APP },
    { "S", "Quote", APP },
    { "T", "SettlementInstructions", APP },
    { "V", "MarketDataRequest", APP },
    { "W", "MarketDataSnapshotFullRefresh", APP },
    { "X", "MarketDataIncrementalRefresh", APP },
    { "Y", "MarketDataRequestReject", APP },
    { "Z", "QuoteCancel", APP },
    { "a", "QuoteStatusRequest", APP },
    { "b", "MassQuoteAcknowledgement", APP },
    { "c", "SecurityDefinitionRequest", APP },
    { "d", "SecurityDefinition", APP },
    { "e", "SecurityStatusRequest", APP },
    { "f", "SecurityStatus", APP },
    { "g", "TradingSessionStatusRequest", APP },
    { "h", "TradingSessionStatus", APP },
    { "i", "MassQuote", APP },
    { "j", "BusinessMessageReject", APP },
    { "k", "BidRequest", APP },
    { "l", "BidResponse", APP },
    { "m", "ListStrikePrice", APP },
    { "n", "XMLnonFIX", SESSION },
    { "o", "RegistrationInstructions", APP },
    { "p", "RegistrationInstructionsResponse", APP },
    { "q", "OrderMassCancelRequest", APP },
    { "r", "OrderMassCancelReport", APP },
    { "s", "NewOrderCross", APP },
    { "t", "CrossOrderCancelReplaceRequest", APP },
    { "u", "CrossOrderCancelRequest", APP },
    { "v", "SecurityTypeRequest", APP },
    { "w", "SecurityTypes", APP },
    { "x", "SecurityListRequest", APP },
    { "y", "SecurityList", APP },
    { "z", "DerivativeSecurityListRequest", APP },
    { "AA", "DerivativeSecurityList", APP },
    { "AB", "NewOrderMultileg", APP },
    { "AC", "MultilegOrderCancelReplace", APP },
    { "AD", "TradeCaptureReportRequest", APP },
    { "AE", "TradeCaptureReport", APP },
    { "AF", "OrderMassStatusRequest", APP },
    { "AG", "QuoteRequestReject", APP },
    { "AH", "RFQRequest", APP },
    { "AI", "QuoteStatusReport", APP },
    { "AJ", "QuoteResponse", APP },
    { "AK", "Confirmation", APP },
    { "AL", "PositionMaintenanceRequest", APP },
    { "AM", "PositionMaintenanceReport", APP },
    { "AN", "RequestForPositions", APP },
    { "AO", "RequestForPositionsAck", APP },
    { "AP", "PositionReport", APP },
    { "AQ", "TradeCaptureReportRequestAck", APP },
    { "AR", "TradeCaptureReportAck", APP },
    { "AS", "AllocationReport", APP },
    { "AT", "AllocationReportAck", APP },
    { "AU", "ConfirmationAck", APP },
    { "AV", "SettlementInstructionRequest", APP },
    { "AW", "AssignmentReport", APP },
    { "AX", "CollateralRequest", APP },
    { "AY", "CollateralAssignment", APP },
    { "AZ", "CollateralResponse", APP },
    { "BA", "CollateralReport", APP },
    { "BB", "CollateralInquiry", APP },
    { "BC", "NetworkCounterpartySystemStatusRequest", APP },
    { "BD", "NetworkCounterpartySystemStatusResponse", APP },
    { "BE", "UserRequest", APP },
    { "BF", "UserResponse", APP },
    { "BG", "CollateralInquiryAck", APP },
    { "BH", "ConfirmationRequest", APP },
};

// FIX 4.4 defines every tag from 1 to 956 except these.
constexpr int UNASSIGNED[] = { 20, 24, 46, 47, 51, 76, 86, 92, 101, 105, 109, 125, 166, 173, 174, 175, 176, 177, 178,
    179, 180, 181, 182, 183, 184, 185, 186, 187, 204, 205, 219, 261, 314, 319, 370, 439, 440, 449, 450, 465, 653, 685,
    809, 831 };

}

const Dictionary &fix44()
{
    static const Dictionary d{ "FIX.4.4", FIELDS, HEADER, MESSAGES, MSG_TYPES, 956, UNASSIGNED };
    return d;
}

}}}
